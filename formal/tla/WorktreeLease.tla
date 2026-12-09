---- MODULE WorktreeLease ----
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
  Worktrees,     \* e.g. {"a", "b", "c"}
  Agents,        \* e.g. {"ag1", "ag2"}
  MaxCrashes,    \* Bound on TTL expiries / crashes
  MaxRewrites,   \* Bound on amend / git reset rewrites
  MaxQuarantines \* Bound on MQ gate rejections

\* Diamond DAG by workspace NAME (never commit SHA):
\*   a (root), b (root), c depends on {"a", "b"}
Deps ==
  ("a" :> {} @@ "b" :> {} @@ "c" :> {"a", "b"})

VARIABLES
  wtState,     \* [Worktrees -> {"Active", "Submitted", "Claimable", "Reaped"}]
  owner,       \* [Worktrees -> Agents \cup {"none"}]
  submitter,   \* [Worktrees -> Agents \cup {"none"}] who last submitted w (accountable on quarantine)
  hasWork,     \* [Worktrees -> BOOLEAN] uncommitted or unlanded work exists
  baseAligned, \* [Worktrees -> BOOLEAN] is_ancestor(refs/mq/base/<w>, HEAD)
  landed,      \* [Worktrees -> BOOLEAN] MONOTONIC: once landed on target, stays TRUE
  archived,    \* [Worktrees -> BOOLEAN] refs/mq/archived/<w> pinned before discard
  landedOrder, \* Seq(Worktrees) exact landing order on target
  crashes,     \* 0..MaxCrashes
  rewrites,    \* 0..MaxRewrites
  quarantines  \* 0..MaxQuarantines

vars == <<wtState, owner, submitter, hasWork, baseAligned, landed, archived,
          landedOrder, crashes, rewrites, quarantines>>

HasLiveDependent(w) ==
  \E c \in Worktrees : w \in Deps[c] /\ wtState[c] # "Reaped"

DepsLanded(w) ==
  \A d \in Deps[w] : landed[d]

TypeOK ==
  /\ wtState \in [Worktrees -> {"Active", "Submitted", "Claimable", "Reaped"}]
  /\ owner \in [Worktrees -> Agents \cup {"none"}]
  /\ submitter \in [Worktrees -> Agents \cup {"none"}]
  /\ hasWork \in [Worktrees -> BOOLEAN]
  /\ baseAligned \in [Worktrees -> BOOLEAN]
  /\ landed \in [Worktrees -> BOOLEAN]
  /\ archived \in [Worktrees -> BOOLEAN]
  /\ crashes \in 0..MaxCrashes
  /\ rewrites \in 0..MaxRewrites
  /\ quarantines \in 0..MaxQuarantines

Init ==
  /\ wtState = [w \in Worktrees |-> "Active"]
  /\ owner = ("a" :> "ag1" @@ "b" :> "ag2" @@ "c" :> "ag1")
  /\ submitter = [w \in Worktrees |-> "none"]
  /\ hasWork = [w \in Worktrees |-> FALSE]
  /\ baseAligned = [w \in Worktrees |-> TRUE]
  /\ landed = [w \in Worktrees |-> FALSE]
  /\ archived = [w \in Worktrees |-> FALSE]
  /\ landedOrder = <<>>
  /\ crashes = 0
  /\ rewrites = 0
  /\ quarantines = 0

\* ---------------------------------------------------------------------------
\* Agent actions while holding an Active lease (1 Lease = 1 Deliverable!)
\* ---------------------------------------------------------------------------

Work(w) ==
  /\ wtState[w] = "Active"
  /\ ~hasWork[w]
  /\ hasWork' = [hasWork EXCEPT ![w] = TRUE]
  /\ UNCHANGED <<submitter, wtState, owner, baseAligned, landed, archived,
                 landedOrder, crashes, rewrites, quarantines>>

\* Amend / git reset WITHIN own commits: named DAG deps & baseAligned stay intact!
RewriteOwn(w) ==
  /\ wtState[w] = "Active"
  /\ hasWork[w]
  /\ rewrites < MaxRewrites
  /\ rewrites' = rewrites + 1
  /\ UNCHANGED <<submitter, wtState, owner, hasWork, baseAligned, landed, archived,
                 landedOrder, crashes, quarantines>>

\* `git reset --hard` PAST refs/mq/base/<w> breaks ancestry until `git mq sync`.
ResetPastBase(w) ==
  /\ wtState[w] = "Active"
  /\ hasWork[w]
  /\ baseAligned[w]
  /\ rewrites < MaxRewrites
  /\ baseAligned' = [baseAligned EXCEPT ![w] = FALSE]
  /\ rewrites' = rewrites + 1
  /\ UNCHANGED <<submitter, wtState, owner, hasWork, landed, archived,
                 landedOrder, crashes, quarantines>>

\* `git mq sync` restacks via `--onto` latest named deps & re-anchors refs/mq/base/<w>.
Sync(w) ==
  /\ wtState[w] = "Active"
  /\ ~baseAligned[w]
  /\ baseAligned' = [baseAligned EXCEPT ![w] = TRUE]
  /\ UNCHANGED <<submitter, wtState, owner, hasWork, landed, archived,
                 landedOrder, crashes, rewrites, quarantines>>

\* Clean exit 1: Discard Active worktree (refuses if live dependent exists; archives if hasWork).
DiscardActive(w) ==
  /\ wtState[w] = "Active"
  /\ ~HasLiveDependent(w)
  /\ wtState' = [wtState EXCEPT ![w] = "Reaped"]
  /\ owner' = [owner EXCEPT ![w] = "none"]
  /\ archived' = [archived EXCEPT ![w] = IF hasWork[w] THEN TRUE ELSE archived[w]]
  /\ UNCHANGED <<submitter, hasWork, baseAligned, landed, landedOrder, crashes, rewrites, quarantines>>

\* Clean exit 2: Submit Active worktree into Merge Queue (strictly requires baseAligned!).
Submit(w) ==
  /\ wtState[w] = "Active"
  /\ hasWork[w]
  /\ baseAligned[w]
  /\ wtState' = [wtState EXCEPT ![w] = "Submitted"]
  /\ owner' = [owner EXCEPT ![w] = "none"]   \* Handed off to MQ; agent is free to lease next task!
  /\ submitter' = [submitter EXCEPT ![w] = owner[w]]
  /\ UNCHANGED <<hasWork, baseAligned, landed, archived,
                 landedOrder, crashes, rewrites, quarantines>>

\* ---------------------------------------------------------------------------
\* Abandonment (TTL expiry / crash) & Unified Claimable Recovery
\* ---------------------------------------------------------------------------

\* TTL expires on Active lease:
\*   - Empty & no live dependent -> auto-reap (0 tokens)!
\*   - Has work (or live dependent needs it) -> Claimable (<=2KB card)!
ExpireLease(w) ==
  /\ wtState[w] = "Active"
  /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ owner' = [owner EXCEPT ![w] = "none"]
  /\ IF ~hasWork[w] /\ ~HasLiveDependent(w) THEN
       wtState' = [wtState EXCEPT ![w] = "Reaped"]
     ELSE
       wtState' = [wtState EXCEPT ![w] = "Claimable"]
  /\ UNCHANGED <<submitter, hasWork, baseAligned, landed, archived, landedOrder, rewrites, quarantines>>

\* CAS claim of an abandoned (expired) lease -- including a quarantined one
\* whose submitter went away. Quarantine itself no longer makes it Claimable.
Claim(a, w) ==
  /\ wtState[w] = "Claimable"
  /\ wtState' = [wtState EXCEPT ![w] = "Active"]
  /\ owner' = [owner EXCEPT ![w] = a]
  /\ UNCHANGED <<submitter, hasWork, baseAligned, landed, archived,
                 landedOrder, crashes, rewrites, quarantines>>

\* Archive-and-discard a Claimable worktree (refuses while live dependents exist).
ArchiveDiscardClaimable(w) ==
  /\ wtState[w] = "Claimable"
  /\ ~HasLiveDependent(w)
  /\ wtState' = [wtState EXCEPT ![w] = "Reaped"]
  /\ archived' = [archived EXCEPT ![w] = IF hasWork[w] THEN TRUE ELSE archived[w]]
  /\ UNCHANGED <<submitter, owner, hasWork, baseAligned, landed, landedOrder, crashes, rewrites, quarantines>>

\* ---------------------------------------------------------------------------
\* Merge Queue Outcomes (respecting named DAG deps!)
\* ---------------------------------------------------------------------------

MQLand(w) ==
  /\ wtState[w] = "Submitted"
  /\ DepsLanded(w)
  /\ landed' = [landed EXCEPT ![w] = TRUE]
  /\ landedOrder' = Append(landedOrder, w)
  /\ wtState' = [wtState EXCEPT ![w] = "Reaped"]
  /\ UNCHANGED <<submitter, owner, hasWork, baseAligned, archived, crashes, rewrites, quarantines>>

\* Gate failure: the lease returns to Active, owned by its SUBMITTER (the
\* accountable owner fixes or cancels it), not Claimable. If that owner goes
\* away, ExpireLease turns it Claimable (salvage = new submission).
MQQuarantine(w) ==
  /\ wtState[w] = "Submitted"
  /\ quarantines < MaxQuarantines
  /\ quarantines' = quarantines + 1
  /\ wtState' = [wtState EXCEPT ![w] = "Active"]
  /\ owner' = [owner EXCEPT ![w] = submitter[w]]
  /\ UNCHANGED <<submitter, hasWork, baseAligned, landed, archived, landedOrder, crashes, rewrites>>

Done ==
  /\ \A w \in Worktrees : wtState[w] = "Reaped"
  /\ UNCHANGED vars

Progress ==
  \E w \in Worktrees :
    \/ Work(w)
    \/ Sync(w)
    \/ Submit(w)
    \/ MQLand(w)
    \/ (\E a \in Agents : Claim(a, w))

Next ==
  \/ (\E w \in Worktrees :
        Work(w) \/ RewriteOwn(w) \/ ResetPastBase(w) \/ Sync(w)
        \/ DiscardActive(w) \/ Submit(w)
        \/ ExpireLease(w) \/ ArchiveDiscardClaimable(w)
        \/ MQLand(w) \/ MQQuarantine(w))
  \/ (\E a \in Agents, w \in Worktrees : Claim(a, w))
  \/ Done

Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

\* ---------------------------------------------------------------------------
\* Safety Invariants
\* ---------------------------------------------------------------------------

\* A submitted/quarantined worktree always knows its accountable submitter.
SubmitterKnown ==
  \A w \in Worktrees : wtState[w] = "Submitted" => submitter[w] \in Agents

SingleActiveOwner ==
  \A w \in Worktrees :
    /\ (wtState[w] = "Active" <=> owner[w] \in Agents)
    /\ (wtState[w] # "Active" => owner[w] = "none")

NoSilentDataLoss ==
  \A w \in Worktrees :
    wtState[w] = "Reaped" => (~hasWork[w] \/ landed[w] \/ archived[w])

NoStaleBaseSubmit ==
  \A w \in Worktrees :
    (wtState[w] = "Submitted" \/ landed[w]) => baseAligned[w]

IndexOf(seq, x) == CHOOSE i \in 1..Len(seq) : seq[i] = x

DAGLandingOrder ==
  \A w \in Worktrees :
    landed[w] =>
      \A d \in Deps[w] :
        /\ landed[d]
        /\ IndexOf(landedOrder, d) < IndexOf(landedOrder, w)

NoOrphanedLiveChild ==
  \A w \in Worktrees :
    wtState[w] # "Reaped" =>
      \A d \in Deps[w] :
        wtState[d] = "Reaped" => landed[d]

NoDoubleLand ==
  \A w \in Worktrees :
    Cardinality({i \in 1..Len(landedOrder) : landedOrder[i] = w}) <= 1

\* ---------------------------------------------------------------------------
\* Liveness
\* ---------------------------------------------------------------------------

EventualConvergence ==
  <>(\A w \in Worktrees : wtState[w] = "Reaped")

====
