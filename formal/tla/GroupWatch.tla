---- MODULE GroupWatch ----
EXTENDS Naturals, FiniteSets, TLC

\* Formal TLA+ model of passive `git mq watch --group <G>` barrier semantics,
\* crash-safe submit-intent reconciliation vs PID death, quarantine dispatch
\* reservation vs fixer claims, replacement membership inheritance, and
\* failure-receipt retention across pruning / empty-lease auto-reap.
\*
\* Matches Astra's irreducible passive-observer architecture:
\*   - No group registry or new lease/item states.
\*   - Watcher never registers watcher PIDs or acquires WatchGuard.
\*   - Observation reconciles submit intent under StateLock before evaluating
\*     Bad (actionable failure) and Busy (unresolved enrolled work).

Leases == {"p", "c", "o"}
Items == {"i_p", "i_c", "i_o", "i_r"}
Groups == {"G1", "G2"}
Sessions == {"S1", "S2"}

WatchGroup == "G1"

\* Static lease enrollment (frozen at enrollment before watch starts):
\*   "p" (parent) and "c" (child depending on "p") belong to WatchGroup ("G1").
\*   "o" belongs to unrelated group "G2" and must never block or fail WatchGroup.
LeaseGroup == ("p" :> "G1" @@ "c" :> "G1" @@ "o" :> "G2")
LeaseOrigin == ("p" :> "S1" @@ "c" :> "S1" @@ "o" :> "S2")
Deps == ("p" :> {} @@ "c" :> {"p"} @@ "o" :> {})
PrimaryItem == ("p" :> "i_p" @@ "c" :> "i_c" @@ "o" :> "i_o")

WatchedLeases == {w \in Leases : LeaseGroup[w] = WatchGroup}

VARIABLES
  lease,                \* [Leases -> {"Active", "Submitted", "Claimable", "Reaped"}]
  leaseGen,             \* [Leases -> 1..2] monotonic generation fencing stale GC
  item,                 \* [Items -> {"Absent", "Queued", "Landed", "Quarantined", "Cancelled", "Pruned"}]
  itemLease,            \* [Items -> Leases \cup {"none"}]
  itemGroup,            \* [Items -> Groups \cup {"none"}]
  itemOrigin,           \* [Items -> Sessions \cup {"none"}]
  pidAlive,             \* [Leases -> BOOLEAN]
  intent,               \* [Leases -> {"None", "Prepared", "Published"}]
  successor,            \* [Items -> Items \cup {"none"}]
  handling,             \* [Items -> {"None", "Reserved", "Claimed"}]
  watcherPidRegistered, \* [Items -> BOOLEAN]
  receipt,              \* [Leases -> BOOLEAN] scoped failure receipt surviving cancel/reap
  result                \* {"Waiting", "Success", "Failure"}

vars == <<lease, leaseGen, item, itemLease, itemGroup, itemOrigin,
          pidAlive, intent, successor, handling, watcherPidRegistered,
          receipt, result>>

\* ---------------------------------------------------------------------------
\* Derived predicates
\* ---------------------------------------------------------------------------

LeaseLanded(w) ==
  \E i \in Items : itemLease[i] = w /\ item[i] = "Landed"

DepsLanded(w) ==
  \A d \in Deps[w] : LeaseLanded(d)

WatchedItems ==
  {i \in Items : itemGroup[i] = WatchGroup /\ item[i] # "Absent"}

\* Actionable unclaimed quarantine on an enrolled item.
ActionableQuarantine(i) ==
  /\ item[i] = "Quarantined"
  /\ handling[i] = "None"

\* Transitive ancestor set (acyclic 2-level DAG: Deps[w]).
RelevantLeases ==
  WatchedLeases \cup UNION {Deps[w] : w \in WatchedLeases}

RelevantItems ==
  {i \in Items :
    item[i] # "Absent" /\ (itemGroup[i] = WatchGroup \/ itemLease[i] \in RelevantLeases)}

\* Any unreconciled intent whose lease process already died must be reconciled
\* under StateLock before Observe or GC inspects state.
HasPendingIntentRecovery ==
  \E w \in Leases :
    (intent[w] = "Published") \/ (intent[w] = "Prepared" /\ ~pidAlive[w])

\* Actionable failure for the watched group (or a transitive blocker):
\*   - Claimable (dead/abandoned unsubmitted lease)
\*   - Retained scoped failure receipt (empty-lease auto-reap on crash or cancel without replacement)
\*   - Unclaimed quarantined item (handling = "None")
Bad ==
  \/ \E w \in RelevantLeases : lease[w] = "Claimable" \/ receipt[w]
  \/ \E i \in RelevantItems : ActionableQuarantine(i)

\* Unresolved work still making progress (or being handled by a live fixer/reservation):
Busy ==
  \/ \E w \in RelevantLeases : lease[w] \in {"Active", "Submitted"}
  \/ \E i \in RelevantItems :
       item[i] = "Queued"
       \/ (item[i] = "Quarantined" /\ handling[i] \in {"Reserved", "Claimed"})

Ready == ~Bad /\ ~Busy

\* ---------------------------------------------------------------------------
\* Type invariant & Initial state
\* ---------------------------------------------------------------------------

TypeOK ==
  /\ lease \in [Leases -> {"Active", "Submitted", "Claimable", "Reaped"}]
  /\ leaseGen \in [Leases -> 1..2]
  /\ item \in [Items -> {"Absent", "Queued", "Landed", "Quarantined", "Cancelled", "Pruned"}]
  /\ itemLease \in [Items -> Leases \cup {"none"}]
  /\ itemGroup \in [Items -> Groups \cup {"none"}]
  /\ itemOrigin \in [Items -> Sessions \cup {"none"}]
  /\ pidAlive \in [Leases -> BOOLEAN]
  /\ intent \in [Leases -> {"None", "Prepared", "Published"}]
  /\ successor \in [Items -> Items \cup {"none"}]
  /\ handling \in [Items -> {"None", "Reserved", "Claimed"}]
  /\ watcherPidRegistered \in [Items -> BOOLEAN]
  /\ receipt \in [Leases -> BOOLEAN]
  /\ result \in {"Waiting", "Success", "Failure"}

Init ==
  /\ lease = [w \in Leases |-> "Active"]
  /\ leaseGen = [w \in Leases |-> 1]
  /\ item = [i \in Items |-> "Absent"]
  /\ itemLease = [i \in Items |-> "none"]
  /\ itemGroup = [i \in Items |-> "none"]
  /\ itemOrigin = [i \in Items |-> "none"]
  /\ pidAlive = [w \in Leases |-> TRUE]
  /\ intent = [w \in Leases |-> "None"]
  /\ successor = [i \in Items |-> "none"]
  /\ handling = [i \in Items |-> "None"]
  /\ watcherPidRegistered = [i \in Items |-> FALSE]
  /\ receipt = [w \in Leases |-> FALSE]
  /\ result = "Waiting"

\* ---------------------------------------------------------------------------
\* Actions (frozen once observer exits so safety checks final state cleanly)
\* ---------------------------------------------------------------------------

\* 1. Persist recoverable submit intent before ref publication.
BeginSubmit(w) ==
  /\ result = "Waiting"
  /\ lease[w] = "Active"
  /\ pidAlive[w]
  /\ intent[w] = "None"
  /\ item[PrimaryItem[w]] = "Absent"
  /\ intent' = [intent EXCEPT ![w] = "Prepared"]
  /\ UNCHANGED <<lease, leaseGen, item, itemLease, itemGroup, itemOrigin,
                 pidAlive, successor, handling, watcherPidRegistered, receipt, result>>

\* 2. Publish queue ref after durable intent record exists.
Publish(w) ==
  /\ result = "Waiting"
  /\ lease[w] = "Active"
  /\ pidAlive[w]
  /\ intent[w] = "Prepared"
  /\ intent' = [intent EXCEPT ![w] = "Published"]
  /\ UNCHANGED <<lease, leaseGen, item, itemLease, itemGroup, itemOrigin,
                 pidAlive, successor, handling, watcherPidRegistered, receipt, result>>

\* 3. Commit published submit atomically under StateLock (even if worker PID died
\*    between Publish and Commit — committed item wins over dead PID!).
Commit(w) ==
  /\ result = "Waiting"
  /\ lease[w] = "Active"
  /\ intent[w] = "Published"
  /\ LET i == PrimaryItem[w] IN
       /\ item[i] = "Absent"
       /\ item' = [item EXCEPT ![i] = "Queued"]
       /\ itemLease' = [itemLease EXCEPT ![i] = w]
       /\ itemGroup' = [itemGroup EXCEPT ![i] = LeaseGroup[w]]
       /\ itemOrigin' = [itemOrigin EXCEPT ![i] = LeaseOrigin[w]]
       /\ lease' = [lease EXCEPT ![w] = "Submitted"]
       /\ intent' = [intent EXCEPT ![w] = "None"]
       /\ UNCHANGED <<leaseGen, pidAlive, successor, handling,
                      watcherPidRegistered, receipt, result>>

\* 4. Worker process dies (crash / OOM / SIGKILL / unsubmitted exit) at any point.
Crash(w) ==
  /\ result = "Waiting"
  /\ lease[w] \in {"Active", "Submitted"}
  /\ pidAlive[w]
  /\ pidAlive' = [pidAlive EXCEPT ![w] = FALSE]
  /\ UNCHANGED <<lease, leaseGen, item, itemLease, itemGroup, itemOrigin,
                 intent, successor, handling, watcherPidRegistered, receipt, result>>

\* 5. Reconcile durable submit intent under StateLock (before GC or Observe):
\*    - Published -> complete Commit (no lost handoff!)
\*    - Prepared + dead PID -> cleanly roll back intent so Expire can act.
Recover(w) ==
  /\ result = "Waiting"
  /\ \/ Commit(w)
     \/ ( /\ lease[w] = "Active"
          /\ intent[w] = "Prepared"
          /\ ~pidAlive[w]
          /\ intent' = [intent EXCEPT ![w] = "None"]
          /\ UNCHANGED <<lease, leaseGen, item, itemLease, itemGroup, itemOrigin,
                         pidAlive, successor, handling, watcherPidRegistered, receipt, result>> )

\* 6. Dead unsubmitted Active lease (after intent reconciliation!) transitions to
\*    Claimable, OR auto-reaps if empty WITH a retained scoped failure receipt so
\*    polling can never turn a crashed empty worker into false Success.
ExpireToClaimable(w) ==
  /\ result = "Waiting"
  /\ lease[w] = "Active"
  /\ ~pidAlive[w]
  /\ intent[w] = "None"
  /\ lease' = [lease EXCEPT ![w] = "Claimable"]
  /\ UNCHANGED <<leaseGen, item, itemLease, itemGroup, itemOrigin,
                 pidAlive, intent, successor, handling, watcherPidRegistered, receipt, result>>

ExpireEmptyAutoReap(w) ==
  /\ result = "Waiting"
  /\ lease[w] = "Active"
  /\ ~pidAlive[w]
  /\ intent[w] = "None"
  /\ \A c \in Leases : w \in Deps[c] => lease[c] = "Reaped"
  /\ lease' = [lease EXCEPT ![w] = "Reaped"]
  /\ receipt' = [receipt EXCEPT ![w] = TRUE]
  /\ UNCHANGED <<leaseGen, item, itemLease, itemGroup, itemOrigin,
                 pidAlive, intent, successor, handling, watcherPidRegistered, result>>

\* 7. Recover a Claimable lease with a new owner & bumped leaseGen (fences stale GC).
ClaimAbandoned(w) ==
  /\ result = "Waiting"
  /\ lease[w] = "Claimable"
  /\ leaseGen[w] < 2
  /\ lease' = [lease EXCEPT ![w] = "Active"]
  /\ leaseGen' = [leaseGen EXCEPT ![w] = @ + 1]
  /\ pidAlive' = [pidAlive EXCEPT ![w] = TRUE]
  /\ UNCHANGED <<item, itemLease, itemGroup, itemOrigin,
                 intent, successor, handling, watcherPidRegistered, receipt, result>>

\* 8. Queued item passes verification and lands (respecting DAG deps).
Land(i) ==
  /\ result = "Waiting"
  /\ item[i] = "Queued"
  /\ LET w == itemLease[i] IN
       /\ w # "none"
       /\ DepsLanded(w)
       /\ item' = [item EXCEPT ![i] = "Landed"]
       /\ lease' = [lease EXCEPT ![w] = "Reaped"]
       /\ UNCHANGED <<leaseGen, itemLease, itemGroup, itemOrigin, pidAlive,
                      intent, successor, handling, watcherPidRegistered, receipt, result>>

\* 9. Queued item fails verify -> atomically persist Quarantine WITH bounded
\*    dispatch reservation before unlocking StateLock to spawn fixer.
QuarantineReserve(i) ==
  /\ result = "Waiting"
  /\ item[i] = "Queued"
  /\ item' = [item EXCEPT ![i] = "Quarantined"]
  /\ handling' = [handling EXCEPT ![i] = "Reserved"]
  /\ UNCHANGED <<lease, leaseGen, itemLease, itemGroup, itemOrigin, pidAlive,
                 intent, successor, watcherPidRegistered, receipt, result>>

\* 10. Fixer claims a reserved (or unclaimed) quarantined item (requires no watcher PID).
ClaimFixer(i) ==
  /\ result = "Waiting"
  /\ item[i] = "Quarantined"
  /\ handling[i] \in {"Reserved", "None"}
  /\ ~watcherPidRegistered[i]
  /\ handling' = [handling EXCEPT ![i] = "Claimed"]
  /\ UNCHANGED <<lease, leaseGen, item, itemLease, itemGroup, itemOrigin,
                 pidAlive, intent, successor, watcherPidRegistered, receipt, result>>

\* 11. Reservation expires / spawn fails / fixer exhausts attempts or crashes ->
\*     explicitly release handling to "None" so Observe wakes immediately!
ExpireHandling(i) ==
  /\ result = "Waiting"
  /\ item[i] = "Quarantined"
  /\ handling[i] \in {"Reserved", "Claimed"}
  /\ handling' = [handling EXCEPT ![i] = "None"]
  /\ UNCHANGED <<lease, leaseGen, item, itemLease, itemGroup, itemOrigin,
                 pidAlive, intent, successor, watcherPidRegistered, receipt, result>>

\* 12. Fixer (or worker) submits spare replacement "i_r" replacing quarantined i:
\*     copies group, immutable origin_session, and lease_id under StateLock.
Replace(i) ==
  /\ result = "Waiting"
  /\ item[i] = "Quarantined"
  /\ i # "i_r"
  /\ item["i_r"] = "Absent"
  /\ item' = [item EXCEPT ![i] = "Cancelled", !["i_r"] = "Queued"]
  /\ itemLease' = [itemLease EXCEPT !["i_r"] = itemLease[i]]
  /\ itemGroup' = [itemGroup EXCEPT !["i_r"] = itemGroup[i]]
  /\ itemOrigin' = [itemOrigin EXCEPT !["i_r"] = itemOrigin[i]]
  /\ successor' = [successor EXCEPT ![i] = "i_r"]
  /\ handling' = [handling EXCEPT ![i] = "None"]
  /\ UNCHANGED <<lease, leaseGen, pidAlive, intent, watcherPidRegistered, receipt, result>>

\* 13. Unreplaced quarantined item is cancelled -> retains failure receipt on its lease
\*     and reaps the lease so subsequent Prune cannot hide the failure.
CancelCascade(i) ==
  /\ result = "Waiting"
  /\ item[i] = "Quarantined"
  /\ successor[i] = "none"
  /\ LET w == itemLease[i] IN
       /\ w # "none"
       /\ item' = [item EXCEPT ![i] = "Cancelled"]
       /\ handling' = [handling EXCEPT ![i] = "None"]
       /\ receipt' = [receipt EXCEPT ![w] = TRUE]
       /\ lease' = [lease EXCEPT ![w] = "Reaped"]
       /\ UNCHANGED <<leaseGen, itemLease, itemGroup, itemOrigin, pidAlive,
                      intent, successor, watcherPidRegistered, result>>

\* 14. Prune cancelled item record (replacement or failure receipt remains visible!).
Prune(i) ==
  /\ result = "Waiting"
  /\ item[i] = "Cancelled"
  /\ item' = [item EXCEPT ![i] = "Pruned"]
  /\ UNCHANGED <<lease, leaseGen, itemLease, itemGroup, itemOrigin, pidAlive,
                 intent, successor, handling, watcherPidRegistered, receipt, result>>

\* 15. Passive group observer (strict snapshot under StateLock after intent recovery).
Observe ==
  /\ result = "Waiting"
  /\ ~HasPendingIntentRecovery
  /\ IF Bad THEN
       result' = "Failure"
     ELSE IF Ready THEN
       result' = "Success"
     ELSE
       result' = "Waiting"
  /\ UNCHANGED <<lease, leaseGen, item, itemLease, itemGroup, itemOrigin,
                 pidAlive, intent, successor, handling, watcherPidRegistered, receipt>>

Terminated ==
  /\ result # "Waiting"
  /\ UNCHANGED vars

Next ==
  \/ Terminated
  \/ Observe
  \/ \E w \in Leases :
       \/ BeginSubmit(w)
       \/ Publish(w)
       \/ Commit(w)
       \/ Crash(w)
       \/ Recover(w)
       \/ ExpireToClaimable(w)
       \/ ExpireEmptyAutoReap(w)
       \/ ClaimAbandoned(w)
  \/ \E i \in Items :
       \/ Land(i)
       \/ QuarantineReserve(i)
       \/ ClaimFixer(i)
       \/ ExpireHandling(i)
       \/ Replace(i)
       \/ CancelCascade(i)
       \/ Prune(i)

Spec ==
  Init
  /\ [][Next]_vars
  /\ WF_vars(Observe)
  /\ \A w \in Leases : WF_vars(Recover(w))
  /\ \A i \in Items : WF_vars(ExpireHandling(i))

\* ---------------------------------------------------------------------------
\* Safety Invariants
\* ---------------------------------------------------------------------------

\* Never report Success while any watched/blocker work is Bad or Busy,
\* or before every watched lease actually landed cleanly without a receipt.
NoFalseDrain ==
  result = "Success" =>
    /\ ~Bad
    /\ ~Busy
    /\ \A w \in WatchedLeases : lease[w] = "Reaped" /\ ~receipt[w] /\ LeaseLanded(w)

\* Never report Failure unless an actionable Bad condition truly holds.
NoFalseFailure ==
  result = "Failure" => Bad

\* Every replacement preserves exact group, immutable origin_session, and lease_id.
MembershipPreserved ==
  \A i \in Items :
    successor[i] # "none" =>
      LET r == successor[i] IN
        /\ itemGroup[r] = itemGroup[i]
        /\ itemOrigin[r] = itemOrigin[i]
        /\ itemLease[r] = itemLease[i]

\* A lease with a Published submit intent never becomes Claimable or gets an
\* abandoned receipt — Recover/Commit always wins over dead PID.
NoLostHandoff ==
  \A w \in Leases :
    intent[w] = "Published" => (lease[w] = "Active" /\ ~receipt[w])

\* Passive group watch never registers watcher PIDs (never suppresses auto-fixer).
NoWatcherInterference ==
  \A i \in Items : ~watcherPidRegistered[i]

\* DAG safety: child "c" never lands before parent "p", and observer never
\* succeeds while child "c" is still unlanded.
NoOrphanedChild ==
  /\ (LeaseLanded("c") => LeaseLanded("p"))
  /\ (result = "Success" => LeaseLanded("c"))

\* ---------------------------------------------------------------------------
\* Temporal Liveness Properties
\* ---------------------------------------------------------------------------

StableDrainReturns ==
  <>[]Ready => <>(result = "Success")

StableFailureReturns ==
  <>[]Bad => <>(result = "Failure")

====
