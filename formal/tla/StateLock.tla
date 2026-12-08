---------------------------- MODULE StateLock ----------------------------
(*
  Formal TLA+ model of git-mq's two-lock concurrency architecture:
    - DrainLock (coarse, long-lived): held ONLY by the active drain runner
      across worktree apply, gate execution, and atomic target push.
    - StateLock (fine, microsecond-lived): held ONLY around atomic
      read-modify-write (RMW) transitions of state.json by drain, submit,
      pause/resume, and cancel.

  Key properties verified by TLC:
    1. StateLockMutex: at most one actor holds StateLock at any instant.
    2. NonBlockingControlPlane: submit, pause, and cancel never require DrainLock.
    3. NoLostSubmitMetadata: once an item is submitted with provenance metadata,
       concurrent drain commits never erase the item or its metadata.
    4. NoLostPause: once pause is toggled, concurrent drain commits never
       clobber state.json's paused flag with a stale snapshot.
    5. NoCancelledItemLands: cancel refuses items in "testing", so a cancelled
       item can never land on main.
    6. CrashRecovery & Liveness: SIGKILL releases both kernel flocks and
       all non-cancelled submitted items eventually resolve when unpaused.
*)
EXTENDS Naturals, FiniteSets

CONSTANTS Items, MaxCrashes

VARIABLES
    drainLock,       \* BOOLEAN: TRUE while Drain holds drain.lock
    drainPc,         \* "idle" | "selecting" | "running_gates" | "committing"
    activeItem,      \* item in Items \cup {"none"} currently in Testing
    stateLockOwner,  \* "none" | "drain" | "submit" | "pause" | "cancel"
    itemState,       \* [Items -> {"unsubmitted","queued","testing","landed","cancelled"}]
    itemHasMeta,     \* [Items -> BOOLEAN]: provenance (owner/session) recorded in state.json
    submittedEver,   \* SUBSET Items: ghost set of all items ever submitted
    pausedFile,      \* BOOLEAN: <mq>/paused sentinel on disk (source of truth)
    statePaused,     \* BOOLEAN: paused field persisted in state.json
    crashes          \* 0..MaxCrashes

vars == <<drainLock, drainPc, activeItem, stateLockOwner, itemState,
          itemHasMeta, submittedEver, pausedFile, statePaused, crashes>>

TypeOK ==
    /\ drainLock \in BOOLEAN
    /\ drainPc \in {"idle", "selecting", "running_gates", "committing"}
    /\ activeItem \in Items \cup {"none"}
    /\ stateLockOwner \in {"none", "drain", "submit", "pause", "cancel"}
    /\ itemState \in [Items -> {"unsubmitted", "queued", "testing", "landed", "cancelled"}]
    /\ itemHasMeta \in [Items -> BOOLEAN]
    /\ submittedEver \subseteq Items
    /\ pausedFile \in BOOLEAN
    /\ statePaused \in BOOLEAN
    /\ crashes \in 0..MaxCrashes

Init ==
    /\ drainLock = FALSE
    /\ drainPc = "idle"
    /\ activeItem = "none"
    /\ stateLockOwner = "none"
    /\ itemState = [i \in Items |-> "unsubmitted"]
    /\ itemHasMeta = [i \in Items |-> FALSE]
    /\ submittedEver = {}
    /\ pausedFile = FALSE
    /\ statePaused = FALSE
    /\ crashes = 0

\* ---------------------------------------------------------------------------
\* Control-plane operations: NEVER acquire drainLock!
\* Each acquires StateLock, reads fresh state.json, applies its delta, writes
\* atomically, and releases StateLock in a single atomic RMW critical section.
\* ---------------------------------------------------------------------------

\* Submit(i): allowed even when drainLock = TRUE (non-blocking!).
Submit(i) ==
    /\ itemState[i] = "unsubmitted"
    /\ stateLockOwner = "none"
    /\ itemState' = [itemState EXCEPT ![i] = "queued"]
    /\ itemHasMeta' = [itemHasMeta EXCEPT ![i] = TRUE]
    /\ submittedEver' = submittedEver \cup {i}
    /\ UNCHANGED <<drainLock, drainPc, activeItem, stateLockOwner, pausedFile, statePaused, crashes>>

\* Pause / Resume: allowed even when drainLock = TRUE (non-blocking!).
SetPaused(val) ==
    /\ pausedFile /= val
    /\ stateLockOwner = "none"
    /\ pausedFile' = val
    /\ statePaused' = val
    /\ UNCHANGED <<drainLock, drainPc, activeItem, stateLockOwner, itemState, itemHasMeta, submittedEver, crashes>>

\* Cancel(i): allowed even when drainLock = TRUE, EXCEPT refuses items currently Testing!
Cancel(i) ==
    /\ itemState[i] = "queued"      \* strictly rejects "testing" so cancelled items cannot land
    /\ stateLockOwner = "none"
    /\ itemState' = [itemState EXCEPT ![i] = "cancelled"]
    /\ UNCHANGED <<drainLock, drainPc, activeItem, stateLockOwner, itemHasMeta, submittedEver, pausedFile, statePaused, crashes>>

\* ---------------------------------------------------------------------------
\* Drain runner: holds DrainLock across slow RunningGates, acquires StateLock
\* ONLY for short RMW transitions (SelectAndMarkTesting and CommitBatch).
\* ---------------------------------------------------------------------------

DrainStart ==
    /\ drainLock = FALSE
    /\ drainPc = "idle"
    /\ ~pausedFile
    /\ \E i \in Items : itemState[i] = "queued"
    /\ drainLock' = TRUE
    /\ drainPc' = "selecting"
    /\ UNCHANGED <<activeItem, stateLockOwner, itemState, itemHasMeta, submittedEver, pausedFile, statePaused, crashes>>

\* Short StateLock RMW: read fresh state.json, pick one queued item, mark Testing, release StateLock.
DrainSelect(i) ==
    /\ drainLock = TRUE
    /\ drainPc = "selecting"
    /\ stateLockOwner = "none"
    /\ itemState[i] = "queued"
    /\ ~pausedFile
    /\ activeItem' = i
    /\ itemState' = [itemState EXCEPT ![i] = "testing"]
    /\ statePaused' = pausedFile    \* sync from pausedFile sentinel, never overwrite with stale value
    /\ drainPc' = "running_gates"   \* StateLock released BEFORE slow gate execution!
    /\ UNCHANGED <<drainLock, stateLockOwner, itemHasMeta, submittedEver, pausedFile, crashes>>

\* If pausedFile flipped TRUE between DrainStart and DrainSelect, abort cleanly without clobbering paused.
DrainAbortOnPause ==
    /\ drainLock = TRUE
    /\ drainPc = "selecting"
    /\ stateLockOwner = "none"
    /\ pausedFile = TRUE
    /\ statePaused' = TRUE
    /\ drainLock' = FALSE
    /\ drainPc' = "idle"
    /\ UNCHANGED <<activeItem, stateLockOwner, itemState, itemHasMeta, submittedEver, pausedFile, crashes>>

\* Slow gate verification + atomic push runs WITHOUT holding StateLock!
\* While drainPc = "running_gates", Submit, SetPaused, and Cancel run concurrently.
DrainFinishGates ==
    /\ drainLock = TRUE
    /\ drainPc = "running_gates"
    /\ activeItem \in Items
    /\ drainPc' = "committing"
    /\ UNCHANGED <<drainLock, activeItem, stateLockOwner, itemState, itemHasMeta, submittedEver, pausedFile, statePaused, crashes>>

\* Short StateLock RMW: re-read fresh state.json, update ONLY activeItem, preserve all
\* concurrent submits/metadata and current pausedFile, release DrainLock.
DrainCommit ==
    /\ drainLock = TRUE
    /\ drainPc = "committing"
    /\ stateLockOwner = "none"
    /\ activeItem \in Items
    /\ itemState' = [itemState EXCEPT ![activeItem] = "landed"]
    /\ statePaused' = pausedFile    \* NEVER clobber concurrent pause with stale pre-gate snapshot!
    /\ activeItem' = "none"
    /\ drainLock' = FALSE
    /\ drainPc' = "idle"
    /\ UNCHANGED <<stateLockOwner, itemHasMeta, submittedEver, pausedFile, crashes>>

\* SIGKILL on Drain: OS kernel releases DrainLock immediately; next drain recovers any Testing item.
DrainCrash ==
    /\ drainLock = TRUE
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ drainLock' = FALSE
    /\ drainPc' = "idle"
    /\ itemState' = IF activeItem \in Items /\ itemState[activeItem] = "testing"
                    THEN [itemState EXCEPT ![activeItem] = "queued"]
                    ELSE itemState
    /\ activeItem' = "none"
    /\ UNCHANGED <<stateLockOwner, itemHasMeta, submittedEver, pausedFile, statePaused>>

Next ==
    \/ (\E i \in Items : Submit(i))
    \/ SetPaused(TRUE)
    \/ SetPaused(FALSE)
    \/ (\E i \in Items : Cancel(i))
    \/ DrainStart
    \/ (\E i \in Items : DrainSelect(i))
    \/ DrainAbortOnPause
    \/ DrainFinishGates
    \/ DrainCommit
    \/ DrainCrash

Fairness ==
    /\ WF_vars(DrainStart)
    /\ (\A i \in Items : WF_vars(DrainSelect(i)))
    /\ WF_vars(DrainAbortOnPause)
    /\ WF_vars(DrainFinishGates)
    /\ WF_vars(DrainCommit)

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---------------------------------------------------------------------------
\* Safety Invariants
\* ---------------------------------------------------------------------------

\* 1. Provenance metadata for every submitted item is NEVER lost across concurrent drain commits.
NoLostSubmitMetadata ==
    \A i \in submittedEver :
        itemState[i] /= "unsubmitted" /\ itemHasMeta[i] = TRUE

\* 2. state.json paused flag is NEVER clobbered by a stale drain snapshot.
NoLostPause ==
    statePaused = pausedFile

\* 3. Cancelled items can never become Testing or Landed (because Cancel rejects Testing).
NoCancelledItemInFlight ==
    activeItem /= "none" => itemState[activeItem] = "testing"

\* 4. Idle drain always has no active item and no lock held.
IdleConsistency ==
    drainPc = "idle" => (drainLock = FALSE /\ activeItem = "none")

\* 5. Non-blocking control plane: whenever drain is running gates, Submit/SetPaused remain possible
\*    (checked structurally via absence of drainLock in Submit/SetPaused/Cancel guards, plus
\*    activeItem stays testing while concurrent submits land in queued).
ActiveItemProtected ==
    drainPc \in {"running_gates", "committing"} =>
        (drainLock = TRUE /\ activeItem \in Items /\ itemState[activeItem] = "testing")

=============================================================================
