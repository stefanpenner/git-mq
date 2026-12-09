---- MODULE FixerDispatch ----
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
  Items,          \* Set of items submitted to the queue
  MaxConcurrent,  \* [fixer].max_concurrent cap
  MaxAttempts     \* [fixer].max_attempts cap

VARIABLES
  itemState,      \* [Items -> {"Queued", "Quarantined", "Resolved"}]
  watcherAlive,   \* [Items -> BOOLEAN]  (watchers/<id>.pid live)
  watcherClaimed, \* [Items -> BOOLEAN]  (live watcher took ownership)
  fixerActive,    \* [Items -> BOOLEAN]  (fixers/<id>.pid live)
  attempts        \* [Items -> 0..MaxAttempts]

vars == <<itemState, watcherAlive, watcherClaimed, fixerActive, attempts>>

ActiveFixers == Cardinality({i \in Items : fixerActive[i]})

Init ==
  /\ itemState \in [Items -> {"Queued"}]
  /\ watcherAlive \in [Items -> BOOLEAN]
  /\ watcherClaimed = [i \in Items |-> FALSE]
  /\ fixerActive = [i \in Items |-> FALSE]
  /\ attempts = [i \in Items |-> 0]

\* Drain quarantines an item.
Quarantine(i) ==
  /\ itemState[i] = "Queued"
  /\ itemState' = [itemState EXCEPT ![i] = "Quarantined"]
  /\ UNCHANGED <<watcherAlive, watcherClaimed, fixerActive, attempts>>

\* Live watcher notices quarantine, claims/handles it, and resolves it.
WatcherHandles(i) ==
  /\ itemState[i] = "Quarantined"
  /\ watcherAlive[i] = TRUE
  /\ ~fixerActive[i]
  /\ watcherClaimed' = [watcherClaimed EXCEPT ![i] = TRUE]
  /\ itemState' = [itemState EXCEPT ![i] = "Resolved"]
  /\ watcherAlive' = [watcherAlive EXCEPT ![i] = FALSE]
  /\ UNCHANGED <<fixerActive, attempts>>

\* Watcher exits or crashes before handling.
WatcherExits(i) ==
  /\ watcherAlive[i] = TRUE
  /\ watcherAlive' = [watcherAlive EXCEPT ![i] = FALSE]
  /\ UNCHANGED <<itemState, watcherClaimed, fixerActive, attempts>>

\* `git mq fix` (from on_fail or sweeper): only dispatches if no live watcher,
\* active fixers < MaxConcurrent, and attempts < MaxAttempts.
DispatchFixer(i) ==
  /\ itemState[i] = "Quarantined"
  /\ ~watcherAlive[i]
  /\ ~watcherClaimed[i]
  /\ ~fixerActive[i]
  /\ ActiveFixers < MaxConcurrent
  /\ attempts[i] < MaxAttempts
  /\ fixerActive' = [fixerActive EXCEPT ![i] = TRUE]
  /\ attempts' = [attempts EXCEPT ![i] = @ + 1]
  /\ UNCHANGED <<itemState, watcherAlive, watcherClaimed>>

\* Spawned fixer takes 3-way exit 1 or 2: submit --replaces or discard.
FixerResolves(i) ==
  /\ fixerActive[i] = TRUE
  /\ fixerActive' = [fixerActive EXCEPT ![i] = FALSE]
  /\ itemState' = [itemState EXCEPT ![i] = "Resolved"]
  /\ UNCHANGED <<watcherAlive, watcherClaimed, attempts>>

\* Spawned fixer takes 3-way exit 3 (escalate/fail): releases pid, stays Quarantined.
FixerFails(i) ==
  /\ fixerActive[i] = TRUE
  /\ fixerActive' = [fixerActive EXCEPT ![i] = FALSE]
  /\ UNCHANGED <<itemState, watcherAlive, watcherClaimed, attempts>>

Done ==
  /\ \A i \in Items :
       itemState[i] = "Resolved"
       \/ (itemState[i] = "Quarantined" /\ attempts[i] = MaxAttempts /\ ~fixerActive[i])
  /\ UNCHANGED vars

Next ==
  \/ Done
  \/ \E i \in Items :
    \/ Quarantine(i)
    \/ WatcherHandles(i)
    \/ WatcherExits(i)
    \/ DispatchFixer(i)
    \/ FixerResolves(i)
    \/ FixerFails(i)

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

\* --- Safety Invariants ---
TypeOK ==
  /\ itemState \in [Items -> {"Queued", "Quarantined", "Resolved"}]
  /\ watcherAlive \in [Items -> BOOLEAN]
  /\ watcherClaimed \in [Items -> BOOLEAN]
  /\ fixerActive \in [Items -> BOOLEAN]
  /\ attempts \in [Items -> 0..MaxAttempts]

NoWatcherFixerRace ==
  \A i \in Items : ~(watcherAlive[i] /\ fixerActive[i])

ConcurrencyBounded ==
  ActiveFixers <= MaxConcurrent

AttemptsBounded ==
  \A i \in Items : attempts[i] <= MaxAttempts

\* --- Liveness: every item eventually resolves or hits MaxAttempts ---
EventuallyHandledOrEscalated ==
  \A i \in Items :
    <>(itemState[i] = "Resolved" \/ (itemState[i] = "Quarantined" /\ attempts[i] = MaxAttempts /\ ~fixerActive[i]))

====
