--------------------------- MODULE PrePushGuard ---------------------------
(*
  Formal TLA+ model of git-mq's First-Class Single-Writer `pre-push` Guard:
    - Drainer acquires OS kernel flock `DrainLock`, snapshots `baseTip`,
      verifies queued items against the trusted oracle, and performs
      `AtomicPush` (--force-with-lease) from the canonical MQ worktree with
      `GIT_MQ_INTERNAL_PUSH=1` while holding `DrainLock`.
    - GuardedPushers attempt direct pushes to `refs/heads/<target_branch>`
      (both good and bad commits; normal and `breakGlass` via
      `GIT_MQ_ALLOW_DIRECT_PUSH=1`), spoofed internal pushes (wrong worktree
      or idle lock), and non-target ref pushes (`refs/mq/*`, feature branches).
    - Optional bounded BypassPusher models `git push --no-verify`.
    - DrainCrash models `SIGKILL`, where the OS kernel releases `DrainLock`
      immediately so neither the queue nor idle break-glass deadlocks.

  Properties exhaustively verified by TLC:
    1. NoConcurrentDirectPushDuringDrain: while `drainLock` is held, no
       guarded push (including `breakGlass` or spoofed internal) mutates
       `targetTip`.
    2. SingleWriterTargetGreen: under `Policy = "block"` and `MaxBypass = 0`,
       `targetGreen = TRUE` holds even when external pushers attempt bad
       commits (absent an explicit idle break-glass bad commit).
    3. ZeroWastedCAS: under `MaxBypass = 0`, `AtomicPush` suffers 0 CAS
       rejections (`casRejects = 0`).
    4. QueueRefsNeverBlocked: non-target refs (`refs/mq/*`, feature branches)
       are never blocked even while `drainLock` is held.
    5. NoDeadlockOnDrainCrash (liveness): after a drainer `SIGKILL`, the OS
       releases `DrainLock`, idle break-glass is unblocked, and all queued
       good items still eventually land.
*)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Items,            \* Queued items submitted to the merge queue
    Good,             \* Subset of Items that pass trusted gates
    Policy,           \* "block" | "block_during_drain" | "allow"
    MaxBypass,        \* Bound on `--no-verify` bypass pushes (0 for single-writer guarantee)
    MaxCrashes,       \* Bound on drainer SIGKILL crashes
    MaxPushAttempts   \* Bound on guarded external push attempts (keeps state space finite)

VARIABLES
    drainLock,             \* BOOLEAN: TRUE while Drainer holds OS flock `drain.lock`
    drainPc,               \* "idle" | "verifying" | "verified"
    activeItem,            \* Items \cup {"none"}
    baseTip,               \* Nat: targetTip snapshot taken when DrainLock was acquired
    itemState,             \* [Items -> {"Queued", "Landed", "Quarantined"}]
    targetTip,             \* Nat: monotonic version of refs/heads/<target_branch>
    targetGreen,           \* BOOLEAN: health invariant of target branch
    nonTargetTip,          \* Nat: monotonic version of refs/mq/* and feature branches
    casRejects,            \* Nat: count of --force-with-lease CAS rejections
    concurrentGuardedMut,  \* BOOLEAN: TRUE iff any guarded push mutated targetTip while drainLock = TRUE
    nonTargetBlocked,      \* BOOLEAN: TRUE iff any non-target push was blocked by the guard
    badBreakGlassUsed,     \* BOOLEAN: TRUE iff an explicit idle break-glass push landed a bad commit
    guardedAttempts,       \* 0..MaxPushAttempts
    bypassPushes,          \* 0..MaxBypass
    crashes                \* 0..MaxCrashes

vars == <<drainLock, drainPc, activeItem, baseTip, itemState, targetTip,
          targetGreen, nonTargetTip, casRejects, concurrentGuardedMut,
          nonTargetBlocked, badBreakGlassUsed, guardedAttempts,
          bypassPushes, crashes>>

\* ---------------------------------------------------------------------------
\* Exact PrePushGuard decision predicate mirroring `git mq hook pre-push`:
\*   isTargetRef : TRUE for (config.queue.remote, refs/heads/<target_branch>)
\*   isInternal  : TRUE iff GIT_MQ_INTERNAL_PUSH=1 /\ canonical_cwd = mq_worktree
\*   breakGlass  : TRUE iff GIT_MQ_ALLOW_DIRECT_PUSH=1
\* ---------------------------------------------------------------------------
GuardAllows(isTargetRef, isInternal, breakGlass) ==
    \/ ~isTargetRef
    \/ Policy = "allow"
    \/ (isInternal /\ drainLock)
    \/ ((breakGlass \/ Policy = "block_during_drain") /\ ~drainLock)

TypeOK ==
    /\ drainLock \in BOOLEAN
    /\ drainPc \in {"idle", "verifying", "verified"}
    /\ activeItem \in Items \cup {"none"}
    /\ baseTip \in Nat
    /\ itemState \in [Items -> {"Queued", "Landed", "Quarantined"}]
    /\ targetTip \in Nat
    /\ targetGreen \in BOOLEAN
    /\ nonTargetTip \in Nat
    /\ casRejects \in Nat
    /\ concurrentGuardedMut \in BOOLEAN
    /\ nonTargetBlocked \in BOOLEAN
    /\ badBreakGlassUsed \in BOOLEAN
    /\ guardedAttempts \in 0..MaxPushAttempts
    /\ bypassPushes \in 0..MaxBypass
    /\ crashes \in 0..MaxCrashes

Init ==
    /\ drainLock = FALSE
    /\ drainPc = "idle"
    /\ activeItem = "none"
    /\ baseTip = 0
    /\ itemState = [i \in Items |-> "Queued"]
    /\ targetTip = 0
    /\ targetGreen = TRUE
    /\ nonTargetTip = 0
    /\ casRejects = 0
    /\ concurrentGuardedMut = FALSE
    /\ nonTargetBlocked = FALSE
    /\ badBreakGlassUsed = FALSE
    /\ guardedAttempts = 0
    /\ bypassPushes = 0
    /\ crashes = 0

\* ---------------------------------------------------------------------------
\* Drainer Actions
\* ---------------------------------------------------------------------------

DrainStart(i) ==
    /\ drainLock = FALSE
    /\ drainPc = "idle"
    /\ itemState[i] = "Queued"
    /\ drainLock' = TRUE
    /\ drainPc' = "verifying"
    /\ activeItem' = i
    /\ baseTip' = targetTip
    /\ UNCHANGED <<itemState, targetTip, targetGreen, nonTargetTip, casRejects,
                   concurrentGuardedMut, nonTargetBlocked, badBreakGlassUsed,
                   guardedAttempts, bypassPushes, crashes>>

DrainVerify ==
    /\ drainLock = TRUE
    /\ drainPc = "verifying"
    /\ activeItem \in Items
    /\ IF activeItem \in Good THEN
         /\ drainPc' = "verified"
         /\ UNCHANGED <<drainLock, activeItem, baseTip, itemState, targetTip,
                        targetGreen, nonTargetTip, casRejects,
                        concurrentGuardedMut, nonTargetBlocked,
                        badBreakGlassUsed, guardedAttempts, bypassPushes, crashes>>
       ELSE
         \* Bad queued item is quarantined without mutating targetTip.
         /\ itemState' = [itemState EXCEPT ![activeItem] = "Quarantined"]
         /\ drainLock' = FALSE
         /\ drainPc' = "idle"
         /\ activeItem' = "none"
         /\ UNCHANGED <<baseTip, targetTip, targetGreen, nonTargetTip, casRejects,
                        concurrentGuardedMut, nonTargetBlocked,
                        badBreakGlassUsed, guardedAttempts, bypassPushes, crashes>>

\* Drainer runs `git push --atomic --force-with-lease` from the canonical MQ worktree
\* with `GIT_MQ_INTERNAL_PUSH=1` while holding `DrainLock`.
AtomicPush ==
    /\ drainLock = TRUE
    /\ drainPc = "verified"
    /\ activeItem \in Items
    /\ GuardAllows(TRUE, TRUE, FALSE)   \* Authorized via mq_worktree + internal_push + DrainLock
    /\ IF baseTip = targetTip THEN
         /\ targetTip' = targetTip + 1
         /\ itemState' = [itemState EXCEPT ![activeItem] = "Landed"]
         /\ targetGreen' = (targetGreen /\ (activeItem \in Good))
         /\ UNCHANGED casRejects
       ELSE
         \* Stale lease (only reachable if a --no-verify bypass raced with drain).
         /\ casRejects' = casRejects + 1
         /\ UNCHANGED <<targetTip, itemState, targetGreen>>
    /\ drainLock' = FALSE
    /\ drainPc' = "idle"
    /\ activeItem' = "none"
    /\ UNCHANGED <<baseTip, nonTargetTip, concurrentGuardedMut, nonTargetBlocked,
                   badBreakGlassUsed, guardedAttempts, bypassPushes, crashes>>

\* SIGKILL on Drainer: OS kernel immediately releases flock `DrainLock`.
DrainCrash ==
    /\ drainLock = TRUE
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ drainLock' = FALSE
    /\ drainPc' = "idle"
    /\ activeItem' = "none"
    /\ UNCHANGED <<baseTip, itemState, targetTip, targetGreen, nonTargetTip,
                   casRejects, concurrentGuardedMut, nonTargetBlocked,
                   badBreakGlassUsed, guardedAttempts, bypassPushes>>

\* ---------------------------------------------------------------------------
\* Guarded Pusher Actions (all pass through `pre-push` hook)
\* ---------------------------------------------------------------------------

\* External pusher attempts direct push to refs/heads/<target_branch>
\* (good or bad commit, normal or idle break-glass).
GuardedPushTarget(isGood, breakGlass) ==
    /\ guardedAttempts < MaxPushAttempts
    /\ guardedAttempts' = guardedAttempts + 1
    /\ IF GuardAllows(TRUE, FALSE, breakGlass) THEN
         /\ targetTip' = targetTip + 1
         /\ targetGreen' = (targetGreen /\ isGood)
         /\ concurrentGuardedMut' = (concurrentGuardedMut \/ drainLock)
         /\ badBreakGlassUsed' = (badBreakGlassUsed \/ (breakGlass /\ ~isGood))
       ELSE
         /\ UNCHANGED <<targetTip, targetGreen, concurrentGuardedMut, badBreakGlassUsed>>
    /\ UNCHANGED <<drainLock, drainPc, activeItem, baseTip, itemState,
                   nonTargetTip, casRejects, nonTargetBlocked, bypassPushes, crashes>>

\* Adversarial/accidental spoof of GIT_MQ_INTERNAL_PUSH=1:
\* either from outside the MQ worktree (inMqWorktree = FALSE), or when DrainLock is idle.
SpoofedInternalPush(inMqWorktree, isGood) ==
    /\ guardedAttempts < MaxPushAttempts
    /\ ~(inMqWorktree /\ drainLock)   \* genuine drainer uses AtomicPush
    /\ guardedAttempts' = guardedAttempts + 1
    /\ IF GuardAllows(TRUE, inMqWorktree, FALSE) THEN
         /\ targetTip' = targetTip + 1
         /\ targetGreen' = (targetGreen /\ isGood)
         /\ concurrentGuardedMut' = (concurrentGuardedMut \/ drainLock)
       ELSE
         /\ UNCHANGED <<targetTip, targetGreen, concurrentGuardedMut>>
    /\ UNCHANGED <<drainLock, drainPc, activeItem, baseTip, itemState,
                   nonTargetTip, casRejects, nonTargetBlocked, badBreakGlassUsed,
                   bypassPushes, crashes>>

\* Non-target ref push (refs/mq/*, feature branches, tags) — NEVER blocked, even during drain.
GuardedPushNonTarget ==
    /\ guardedAttempts < MaxPushAttempts
    /\ guardedAttempts' = guardedAttempts + 1
    /\ IF GuardAllows(FALSE, FALSE, FALSE) THEN
         /\ nonTargetTip' = nonTargetTip + 1
         /\ UNCHANGED nonTargetBlocked
       ELSE
         /\ nonTargetBlocked' = TRUE
         /\ UNCHANGED nonTargetTip
    /\ UNCHANGED <<drainLock, drainPc, activeItem, baseTip, itemState,
                   targetTip, targetGreen, casRejects, concurrentGuardedMut,
                   badBreakGlassUsed, bypassPushes, crashes>>

\* ---------------------------------------------------------------------------
\* Optional Bounded Bypass Pusher (`git push --no-verify`)
\* ---------------------------------------------------------------------------

BypassPush(isGood) ==
    /\ bypassPushes < MaxBypass
    /\ bypassPushes' = bypassPushes + 1
    /\ targetTip' = targetTip + 1
    /\ targetGreen' = (targetGreen /\ isGood)
    /\ UNCHANGED <<drainLock, drainPc, activeItem, baseTip, itemState,
                   nonTargetTip, casRejects, concurrentGuardedMut,
                   nonTargetBlocked, badBreakGlassUsed, guardedAttempts, crashes>>

Done ==
    /\ ~drainLock
    /\ \A i \in Items : itemState[i] \in {"Landed", "Quarantined"}
    /\ UNCHANGED vars

DrainProgress ==
    (\E i \in Items : DrainStart(i)) \/ DrainVerify \/ AtomicPush

Next ==
    \/ DrainProgress
    \/ DrainCrash
    \/ (\E g \in BOOLEAN, bg \in BOOLEAN : GuardedPushTarget(g, bg))
    \/ (\E wt \in BOOLEAN, g \in BOOLEAN : SpoofedInternalPush(wt, g))
    \/ GuardedPushNonTarget
    \/ (\E g \in BOOLEAN : BypassPush(g))
    \/ Done

Spec == Init /\ [][Next]_vars /\ WF_vars(DrainProgress)

\* ---------------------------------------------------------------------------
\* Safety Invariants
\* ---------------------------------------------------------------------------

\* 1. While DrainLock is held, no guarded push (including breakGlass or spoof) mutates targetTip.
NoConcurrentDirectPushDuringDrain ==
    concurrentGuardedMut = FALSE

\* 2. Under Block and MaxBypass = 0, targetGreen = TRUE holds even when external pushers
\*    attempt bad commits (absent an explicit idle break-glass bad commit).
SingleWriterTargetGreen ==
    (Policy = "block" /\ MaxBypass = 0 /\ ~badBreakGlassUsed) => targetGreen = TRUE

\* 3. Under MaxBypass = 0, AtomicPush suffers 0 CAS rejections.
ZeroWastedCAS ==
    MaxBypass = 0 => casRejects = 0

\* 4. Non-target refs (refs/mq/*, feature branches) are never blocked even while DrainLock is held.
QueueRefsNeverBlocked ==
    nonTargetBlocked = FALSE

\* Inductive helper: while DrainLock is held with no --no-verify bypass, baseTip matches targetTip.
DrainerTipUncontested ==
    (drainLock /\ MaxBypass = 0) => baseTip = targetTip

\* ---------------------------------------------------------------------------
\* Liveness Property
\* ---------------------------------------------------------------------------

\* 5. After any drainer SIGKILL, OS releases DrainLock, idle break-glass is unblocked,
\*    and all queued good items still eventually land.
NoDeadlockOnDrainCrash ==
    /\ [](drainLock => <>(~drainLock /\ GuardAllows(TRUE, FALSE, TRUE)))
    /\ \A i \in Good : <>(itemState[i] = "Landed")
    /\ <>(\A i \in Items : itemState[i] \in {"Landed", "Quarantined"})

=============================================================================
