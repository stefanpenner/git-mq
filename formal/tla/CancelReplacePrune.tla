---- MODULE CancelReplacePrune ----
EXTENDS FiniteSets, TLC

CONSTANTS
  Items

VARIABLES
  itemState,    \* [Items -> {"NotSubmitted", "Queued", "Testing", "Landed", "Quarantined", "Cancelled"}]
  inState,      \* [Items -> BOOLEAN] whether item record is retained in state.json
  deps,         \* [Items -> SUBSET Items] `after` dependencies
  queueRef,     \* [Items -> BOOLEAN] refs/mq/queue/<id> exists
  failedRef,    \* [Items -> BOOLEAN] refs/mq/failed/<id> exists
  watcherAlive  \* [Items -> BOOLEAN] watchers/<id>.pid is live

vars == <<itemState, inState, deps, queueRef, failedRef, watcherAlive>>

DepSatisfied(d) ==
  IF inState[d] THEN itemState[d] = "Landed" ELSE TRUE

\* Transitive `after` ancestors / descendants under the CURRENT deps.
RECURSIVE Anc(_)
Anc(i) == UNION {{d} \cup Anc(d) : d \in deps[i]}
Desc(i) == {k \in Items : inState[k] /\ i \in Anc(k)}

\* "blocked": Queued behind a Quarantined (active failure) ancestor. It HOLDS
\* (stays Queued, never admitted) until the failure is replaced or cancelled;
\* who owes that is modeled in StackOwnership.tla.
Blocked(i) ==
  /\ itemState[i] = "Queued"
  /\ \E d \in Anc(i) : inState[d] /\ itemState[d] = "Quarantined"

HasLiveDependent(i) ==
  \E k \in Items :
    /\ inState[k]
    /\ itemState[k] \in {"Queued", "Testing"}
    /\ i \in deps[k]

Init ==
  /\ itemState = ("a" :> "Queued" @@ "b" :> "Queued" @@ "c" :> "NotSubmitted")
  /\ inState = ("a" :> TRUE @@ "b" :> TRUE @@ "c" :> FALSE)
  /\ deps = ("a" :> {} @@ "b" :> {"a"} @@ "c" :> {})
  /\ queueRef = ("a" :> TRUE @@ "b" :> TRUE @@ "c" :> FALSE)
  /\ failedRef = [i \in Items |-> FALSE]
  /\ watcherAlive \in {f \in [Items -> BOOLEAN] : ~f["c"]}

\* Submit replacement `new` for `old` (queued or quarantined):
\* marks `old` Cancelled, deletes `old`'s queue & failed refs, enqueues `new`,
\* and retargets EVERY not-Landed dependent's `after` from `old` to `new`
\* (Queued, blocked, Quarantined alike), so nothing is left behind `old`.
SubmitReplacement(old, new) ==
  /\ old # new
  /\ inState[old]
  /\ itemState[old] \in {"Queued", "Quarantined"}
  /\ itemState[new] = "NotSubmitted"
  /\ ~inState[new]
  /\ itemState' = [itemState EXCEPT ![old] = "Cancelled", ![new] = "Queued"]
  /\ inState' = [inState EXCEPT ![new] = TRUE]
  /\ queueRef' = [queueRef EXCEPT ![old] = FALSE, ![new] = TRUE]
  /\ failedRef' = [failedRef EXCEPT ![old] = FALSE]
  /\ deps' = [k \in Items |->
       IF itemState[k] # "Landed" /\ old \in deps[k]
       THEN (deps[k] \ {old}) \cup {new}
       ELSE deps[k]]
  /\ UNCHANGED <<watcherAlive>>

\* Cancel an item in Queued or Quarantined AND every unlanded descendant
\* (their waiters get "parent cancelled" as their answer); removes queue/failed
\* refs. Refused while any descendant is mid-test.
Doomed(i) == {i} \cup {k \in Desc(i) : itemState[k] \notin {"Landed", "Cancelled"}}
CancelItem(i) ==
  /\ inState[i]
  /\ itemState[i] \in {"Queued", "Quarantined"}
  /\ \A k \in Desc(i) : itemState[k] # "Testing"
  /\ itemState' = [k \in Items |-> IF k \in Doomed(i) THEN "Cancelled" ELSE itemState[k]]
  /\ queueRef' = [k \in Items |-> IF k \in Doomed(i) THEN FALSE ELSE queueRef[k]]
  /\ failedRef' = [k \in Items |-> IF k \in Doomed(i) THEN FALSE ELSE failedRef[k]]
  /\ UNCHANGED <<inState, deps, watcherAlive>>

\* Scheduler admits a Queued item whose dependencies are all satisfied (mirrors scheduler.rs).
StartTesting(i) ==
  /\ inState[i]
  /\ itemState[i] = "Queued"
  /\ \A d \in deps[i] : DepSatisfied(d)
  /\ itemState' = [itemState EXCEPT ![i] = "Testing"]
  /\ UNCHANGED <<inState, deps, queueRef, failedRef, watcherAlive>>

\* Testing succeeds: item lands and queueRef is removed.
FinishTestingLand(i) ==
  /\ inState[i]
  /\ itemState[i] = "Testing"
  /\ itemState' = [itemState EXCEPT ![i] = "Landed"]
  /\ queueRef' = [queueRef EXCEPT ![i] = FALSE]
  /\ UNCHANGED <<inState, deps, failedRef, watcherAlive>>

\* Testing fails: item is quarantined with a failure ref and queueRef removed.
FinishTestingQuarantine(i) ==
  /\ inState[i]
  /\ itemState[i] = "Testing"
  /\ itemState' = [itemState EXCEPT ![i] = "Quarantined"]
  /\ queueRef' = [queueRef EXCEPT ![i] = FALSE]
  /\ failedRef' = [failedRef EXCEPT ![i] = TRUE]
  /\ UNCHANGED <<inState, deps, watcherAlive>>

\* Safety net (scheduler `dep_cancelled`): a Queued item whose dependency is
\* Cancelled and was not replaced (a replaced dep has no dependents left) is
\* Cancelled too. A Quarantined dependency does NOT cascade: the item is
\* blocked and stays Queued (no DepFailed). CancelItem's cascade makes this
\* unreachable here (see NoQueuedBehindCancelled); kept to mirror the code.
ParentCancelled(i) ==
  /\ inState[i]
  /\ itemState[i] = "Queued"
  /\ \E d \in deps[i] : inState[d] /\ itemState[d] = "Cancelled"
  /\ itemState' = [itemState EXCEPT ![i] = "Cancelled"]
  /\ queueRef' = [queueRef EXCEPT ![i] = FALSE]
  /\ failedRef' = [failedRef EXCEPT ![i] = FALSE]
  /\ UNCHANGED <<inState, deps, watcherAlive>>

\* Watcher observes terminal state (Landed, Quarantined, Cancelled) and exits cleanly.
WatcherObserveAndExit(i) ==
  /\ watcherAlive[i]
  /\ itemState[i] \in {"Landed", "Quarantined", "Cancelled"}
  /\ watcherAlive' = [watcherAlive EXCEPT ![i] = FALSE]
  /\ UNCHANGED <<itemState, inState, deps, queueRef, failedRef>>

\* Watcher process dies (dead PID detected by `active_watcher_pid`).
WatcherCrash(i) ==
  /\ watcherAlive[i]
  /\ watcherAlive' = [watcherAlive EXCEPT ![i] = FALSE]
  /\ UNCHANGED <<itemState, inState, deps, queueRef, failedRef>>

\* Auto-prune a Cancelled item from state.json ONLY when no watcher is live
\* and no Queued/Testing item still depends on it.
PruneCancelled(i) ==
  /\ inState[i]
  /\ itemState[i] = "Cancelled"
  /\ ~watcherAlive[i]
  /\ ~HasLiveDependent(i)
  /\ inState' = [inState EXCEPT ![i] = FALSE]
  /\ UNCHANGED <<itemState, deps, queueRef, failedRef, watcherAlive>>

Settled(i) ==
  \/ itemState[i] \in {"NotSubmitted", "Landed", "Quarantined"}
  \/ (itemState[i] = "Cancelled" /\ ~inState[i])
  \/ Blocked(i)

Done ==
  /\ \A i \in Items : Settled(i)
  /\ \A i \in Items : ~watcherAlive[i]
  /\ UNCHANGED vars

Next ==
  \/ Done
  \/ SubmitReplacement("a", "c")
  \/ \E i \in Items :
       \/ CancelItem(i)
       \/ StartTesting(i)
       \/ FinishTestingLand(i)
       \/ FinishTestingQuarantine(i)
       \/ ParentCancelled(i)
       \/ WatcherObserveAndExit(i)
       \/ WatcherCrash(i)
       \/ PruneCancelled(i)

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

\* --- Safety Invariants ---

TypeOK ==
  /\ itemState \in [Items -> {"NotSubmitted", "Queued", "Testing", "Landed", "Quarantined", "Cancelled"}]
  /\ inState \in [Items -> BOOLEAN]
  /\ deps \in [Items -> SUBSET Items]
  /\ queueRef \in [Items -> BOOLEAN]
  /\ failedRef \in [Items -> BOOLEAN]
  /\ watcherAlive \in [Items -> BOOLEAN]

NoStaleRefsOnCancelled ==
  \A i \in Items : itemState[i] = "Cancelled" => (~queueRef[i] /\ ~failedRef[i])

NoPrematureDepAdmission ==
  \A i \in Items :
    itemState[i] \in {"Testing", "Landed"} =>
      \A d \in deps[i] : itemState[d] = "Landed"

NoOrphanedLiveWatcher ==
  \A i \in Items : watcherAlive[i] => inState[i]

\* Cancellation cascades atomically: no Queued item is left behind a
\* Cancelled (retained) dependency.
NoQueuedBehindCancelled ==
  \A i \in Items : itemState[i] = "Queued" =>
    \A d \in deps[i] : ~(inState[d] /\ itemState[d] = "Cancelled")

\* Only a real test failure quarantines: no DepFailed quarantine exists, so
\* every Quarantined item has all its deps Landed (it was admitted).
QuarantineOnlyFromTesting ==
  \A i \in Items : itemState[i] = "Quarantined" =>
    \A d \in deps[i] : itemState[d] = "Landed"

\* --- Liveness Properties ---

CancelledEventuallyPruned ==
  \A i \in Items : (itemState[i] = "Cancelled") ~> (~inState[i])

\* Every item ends landed, quarantined, cancelled-and-pruned, or blocked
\* behind a live Quarantined dependency (an acceptable end state here).
AllSubmittedEventuallyResolve ==
  <>(\A i \in Items : Settled(i))

====
