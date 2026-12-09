---- MODULE MergeQueue ----
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
  Runners,           \* Set of runner processes competing for DrainLock
  Items,             \* Submitted & preflight-checked queue items
  Good,              \* Items passing the trusted target oracle
  PreflightConflict, \* Conflicting submissions rejected before entering Queued
  Dep,               \* Function [Items -> SUBSET Items] for --after edges
  MaxExtPush,        \* Bound on concurrent external pushes to target
  MaxCrashes         \* Bound on SIGKILL crashes for finite liveness check

\* Example DAG for model checking: b depends on a (good); d depends on c (bad);
\* e (good) depends on d, so it is blocked transitively once c is quarantined;
\* p conflicts with target and is rejected at submit preflight before entering Queued.
DepDef ==
  ("a" :> {} @@ "b" :> {"a"} @@ "c" :> {} @@ "d" :> {"c"} @@ "e" :> {"d"} @@ "p" :> {})

VARIABLES
  lock,         \* Runner holding OS flock (DrainLock), or "none"
  spawned,      \* [Runners -> BOOLEAN] concurrent auto-drain runners spawned by submitters
  pc,           \* [Runners -> {"idle", "locked", "verified"}]
  activeBatch,  \* [Runners -> SUBSET Items]
  baseTip,      \* [Runners -> Nat] target version at verify start
  trustedCfg,   \* [Runners -> BOOLEAN] config read from baseTip, never candidate
  itemState,    \* [Items -> {"Pending", "Queued", "Landed", "Quarantined", "Rejected"}]
  targetTip,    \* Monotonic target branch version
  targetGreen,  \* Target branch health invariant
  landCount,    \* [Items -> Nat] landing count per item
  extPushes,    \* Count of concurrent external pushes
  crashes       \* Count of SIGKILL crashes

vars == <<lock, spawned, pc, activeBatch, baseTip, trustedCfg, itemState,
          targetTip, targetGreen, landCount, extPushes, crashes>>

Oracle(B) == B \subseteq Good

Ready(i, B) ==
  /\ itemState[i] = "Queued"
  /\ \A d \in Dep[i] : itemState[d] = "Landed" \/ d \in B

\* Transitive `--after` ancestors (Dep is acyclic).
RECURSIVE Anc(_)
Anc(i) == UNION {{d} \cup Anc(d) : d \in Dep[i]}

\* "blocked": Queued behind a Quarantined ancestor. Blocked items HOLD (stay
\* Queued); they are never batched and never quarantined on their parent's
\* behalf (no DepFailed). Who unblocks them -- the quarantined item's owner
\* fixing/abandoning it, or a waiter reaping it once the owner is gone -- is
\* modeled in StackOwnership.tla; here a Quarantined item is simply final.
Blocked(i) ==
  /\ itemState[i] = "Queued"
  /\ \E d \in Anc(i) : itemState[d] = "Quarantined"

\* Something a drain can make progress on right now.
AnyReady == \E i \in Items : Ready(i, {})

Init ==
  /\ lock = "none"
  /\ spawned = [r \in Runners |-> FALSE]
  /\ pc = [r \in Runners |-> "idle"]
  /\ activeBatch = [r \in Runners |-> {}]
  /\ baseTip = [r \in Runners |-> 0]
  /\ trustedCfg = [r \in Runners |-> FALSE]
  /\ itemState = [i \in Items |-> IF i \in PreflightConflict THEN "Pending" ELSE "Queued"]
  /\ targetTip = 0
  /\ targetGreen = TRUE
  /\ landCount = [i \in Items |-> 0]
  /\ extPushes = 0
  /\ crashes = 0

\* Pure-Git merge-tree preflight rejects conflicting submissions BEFORE entering Queued.
PreflightReject(i) ==
  /\ itemState[i] = "Pending"
  /\ i \in PreflightConflict
  /\ itemState' = [itemState EXCEPT ![i] = "Rejected"]
  /\ UNCHANGED <<lock, spawned, pc, activeBatch, baseTip, trustedCfg,
                 targetTip, targetGreen, landCount, extPushes, crashes>>

\* Non-blocking auto-drain spawn: concurrent submitters may both see lock = "none"
\* and spawn competing drainers; at most one wins DrainLock in AcquireAndPick.
AutoDrainSpawn(r) ==
  /\ lock = "none"
  /\ ~spawned[r]
  /\ AnyReady
  /\ spawned' = [spawned EXCEPT ![r] = TRUE]
  /\ UNCHANGED <<lock, pc, activeBatch, baseTip, trustedCfg, itemState,
                 targetTip, targetGreen, landCount, extPushes, crashes>>

\* Racing auto-drain runner that loses DrainLock::try_acquire exits cleanly with zero error.
AutoDrainLoseLock(r) ==
  /\ spawned[r]
  /\ pc[r] = "idle"
  /\ lock # "none"
  /\ spawned' = [spawned EXCEPT ![r] = FALSE]
  /\ UNCHANGED <<lock, pc, activeBatch, baseTip, trustedCfg, itemState,
                 targetTip, targetGreen, landCount, extPushes, crashes>>

\* Spawned auto-drain runner exits cleanly once nothing is READY (blocked
\* items may remain Queued; a drain cannot help them).
AutoDrainExitIdle(r) ==
  /\ spawned[r]
  /\ pc[r] = "idle"
  /\ lock = "none"
  /\ ~AnyReady
  /\ spawned' = [spawned EXCEPT ![r] = FALSE]
  /\ UNCHANGED <<lock, pc, activeBatch, baseTip, trustedCfg, itemState,
                 targetTip, targetGreen, landCount, extPushes, crashes>>

\* Runner acquires flock, snapshots baseTip, loads trusted .mq.toml, selects ready batch.
AcquireAndPick(r) ==
  /\ spawned[r]
  /\ lock = "none"
  /\ pc[r] = "idle"
  /\ \E B \in ((SUBSET Items) \ {{}}) :
       /\ \A i \in B : Ready(i, B)
       /\ lock' = r
       /\ pc' = [pc EXCEPT ![r] = "locked"]
       /\ activeBatch' = [activeBatch EXCEPT ![r] = B]
       /\ baseTip' = [baseTip EXCEPT ![r] = targetTip]
       /\ trustedCfg' = [trustedCfg EXCEPT ![r] = TRUE]
  /\ UNCHANGED <<spawned, itemState, targetTip, targetGreen, landCount, extPushes, crashes>>

\* Runner verifies activeBatch with trusted config; bisects on multi-item failure.
Verify(r) ==
  /\ lock = r
  /\ pc[r] = "locked"
  /\ trustedCfg[r] = TRUE
  /\ IF Oracle(activeBatch[r]) THEN
       /\ pc' = [pc EXCEPT ![r] = "verified"]
       /\ UNCHANGED <<lock, spawned, activeBatch, baseTip, trustedCfg,
                      itemState, targetTip, targetGreen, landCount, extPushes, crashes>>
     ELSE IF Cardinality(activeBatch[r]) = 1 THEN
       /\ \E i \in activeBatch[r] :
            itemState' = [itemState EXCEPT ![i] = "Quarantined"]
       /\ lock' = "none"
       /\ pc' = [pc EXCEPT ![r] = "idle"]
       /\ activeBatch' = [activeBatch EXCEPT ![r] = {}]
       /\ trustedCfg' = [trustedCfg EXCEPT ![r] = FALSE]
       /\ UNCHANGED <<spawned, baseTip, targetTip, targetGreen, landCount, extPushes, crashes>>
     ELSE
       \* Bisect: narrow to a strictly smaller ready non-empty sub-batch.
       /\ \E sub \in ((SUBSET activeBatch[r]) \ {{}, activeBatch[r]}) :
            /\ \A i \in sub : Ready(i, sub)
            /\ activeBatch' = [activeBatch EXCEPT ![r] = sub]
       /\ UNCHANGED <<lock, spawned, pc, baseTip, trustedCfg,
                      itemState, targetTip, targetGreen, landCount, extPushes, crashes>>

\* Single atomic CAS linearization: git push --atomic --force-with-lease.
AtomicPush(r) ==
  /\ lock = r
  /\ pc[r] = "verified"
  /\ trustedCfg[r] = TRUE
  /\ IF baseTip[r] = targetTip THEN
       /\ targetTip' = targetTip + 1
       /\ itemState' = [i \in Items |->
            IF i \in activeBatch[r] THEN "Landed" ELSE itemState[i]]
       /\ landCount' = [i \in Items |->
            IF i \in activeBatch[r] THEN landCount[i] + 1 ELSE landCount[i]]
       /\ targetGreen' = (targetGreen /\ Oracle(activeBatch[r]))
     ELSE
       \* CAS rejected by concurrent external push; zero partial mutation.
       /\ UNCHANGED <<targetTip, itemState, landCount, targetGreen>>
  /\ lock' = "none"
  /\ pc' = [pc EXCEPT ![r] = "idle"]
  /\ activeBatch' = [activeBatch EXCEPT ![r] = {}]
  /\ trustedCfg' = [trustedCfg EXCEPT ![r] = FALSE]
  /\ UNCHANGED <<spawned, baseTip, extPushes, crashes>>

\* Concurrent external push to target branch by another user or CI.
ExternalPush ==
  /\ extPushes < MaxExtPush
  /\ targetTip' = targetTip + 1
  /\ extPushes' = extPushes + 1
  /\ UNCHANGED <<lock, spawned, pc, activeBatch, baseTip, trustedCfg,
                 itemState, targetGreen, landCount, crashes>>

\* SIGKILL at any point while holding flock; kernel releases flock cleanly.
Crash(r) ==
  /\ crashes < MaxCrashes
  /\ lock = r
  /\ lock' = "none"
  /\ spawned' = [spawned EXCEPT ![r] = FALSE]
  /\ pc' = [pc EXCEPT ![r] = "idle"]
  /\ activeBatch' = [activeBatch EXCEPT ![r] = {}]
  /\ trustedCfg' = [trustedCfg EXCEPT ![r] = FALSE]
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<baseTip, itemState, targetTip, targetGreen, landCount, extPushes>>

Terminal(i) == itemState[i] \in {"Landed", "Quarantined", "Rejected"}

Done ==
  /\ \A i \in Items : Terminal(i) \/ Blocked(i)
  /\ \A r \in Runners : ~spawned[r]
  /\ UNCHANGED vars

Progress ==
  \/ (\E i \in Items : PreflightReject(i))
  \/ (\E r \in Runners :
        AutoDrainSpawn(r) \/ AutoDrainLoseLock(r) \/ AutoDrainExitIdle(r)
        \/ AcquireAndPick(r) \/ Verify(r) \/ AtomicPush(r))

Next ==
  Progress \/ ExternalPush \/ (\E r \in Runners : Crash(r)) \/ Done

Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

\* --- 7 Safety Invariants ---

MutualExclusion ==
  /\ Cardinality({r \in Runners : pc[r] # "idle"}) <= 1
  /\ \A r \in Runners : pc[r] # "idle" => (lock = r /\ spawned[r])

VerifiedBeforeLand ==
  /\ \A r \in Runners : pc[r] = "verified" => (trustedCfg[r] /\ Oracle(activeBatch[r]))
  /\ \A i \in Items : itemState[i] = "Landed" => i \in Good

NoSilentLoss ==
  \A i \in Items :
    /\ itemState[i] \in {"Pending", "Queued", "Landed", "Quarantined", "Rejected"}
    /\ (itemState[i] = "Rejected" => (i \in PreflightConflict /\ landCount[i] = 0))

NoDoubleLand ==
  \A i \in Items :
    /\ landCount[i] <= 1
    /\ (itemState[i] = "Landed" <=> landCount[i] = 1)

DepRespect ==
  \A i \in Items :
    itemState[i] = "Landed" => \A d \in Dep[i] : itemState[d] = "Landed"

TargetAlwaysGreen == targetGreen = TRUE

\* Blocked items are never picked into a batch (and so never quarantined
\* for their ancestor's failure).
BlockedNeverBatched ==
  \A r \in Runners : \A i \in activeBatch[r] : ~Blocked(i)

\* --- 2 Liveness Properties ---

\* Every item ends terminal or blocked behind a quarantined ancestor
\* (unblocking is StackOwnership.tla's obligation, not the drain's).
EventualResolution ==
  <>(\A i \in Items : Terminal(i) \/ Blocked(i))

\* (Ancestors, not just direct deps: e is good but sits behind bad c.)
GoodItemsLand ==
  \A i \in Good :
    (\A d \in Anc(i) : d \in Good) => <>(itemState[i] = "Landed")

====
