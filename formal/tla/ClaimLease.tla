---- MODULE ClaimLease ----
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
  Fixers,      \* Set of concurrent fixer agents racing to claim quarantined failures
  Items,       \* Set of quarantined failure items
  MaxCrashes,  \* Bound on fixer crashes for finite liveness model checking
  MaxExpiries  \* Bound on TTL lease expirations

VARIABLES
  status,       \* [Items -> {"Failed", "Resolved"}]
  leaseOwner,   \* [Items -> Fixers \cup {"none"}]  (refs/mq/claimed/<item>)
  leaseEpoch,   \* [Items -> Nat]                   (commit SHA on refs/mq/claimed/<item>)
  leaseExpired, \* [Items -> BOOLEAN]               (now > expires_at)
  fixerItem,    \* [Fixers -> Items \cup {"none"}]  (item fixer is currently repairing)
  fixerEpoch,   \* [Fixers -> Nat]                  (lease SHA won by fixer)
  crashes,      \* Total fixer crashes so far
  expiries      \* Total TTL expirations so far

vars == <<status, leaseOwner, leaseEpoch, leaseExpired,
          fixerItem, fixerEpoch, crashes, expiries>>

Init ==
  /\ status = [i \in Items |-> "Failed"]
  /\ leaseOwner = [i \in Items |-> "none"]
  /\ leaseEpoch = [i \in Items |-> 0]
  /\ leaseExpired = [i \in Items |-> FALSE]
  /\ fixerItem = [f \in Fixers |-> "none"]
  /\ fixerEpoch = [f \in Fixers |-> 0]
  /\ crashes = 0
  /\ expiries = 0

\* Atomic Git CAS: create refs/mq/claimed/<i> expecting old = 0000...0000 ("none").
ClaimFresh(f, i) ==
  /\ status[i] = "Failed"
  /\ leaseOwner[i] = "none"
  /\ fixerItem[f] = "none"
  /\ leaseOwner' = [leaseOwner EXCEPT ![i] = f]
  /\ leaseEpoch' = [leaseEpoch EXCEPT ![i] = @ + 1]
  /\ leaseExpired' = [leaseExpired EXCEPT ![i] = FALSE]
  /\ fixerItem' = [fixerItem EXCEPT ![f] = i]
  /\ fixerEpoch' = [fixerEpoch EXCEPT ![f] = leaseEpoch[i] + 1]
  /\ UNCHANGED <<status, crashes, expiries>>

\* Crashed owner's orphaned lease always expires eventually (unbounded).
OrphanLeaseExpires(i) ==
  /\ status[i] = "Failed"
  /\ leaseOwner[i] # "none"
  /\ leaseExpired[i] = FALSE
  /\ fixerItem[leaseOwner[i]] # i
  /\ leaseExpired' = [leaseExpired EXCEPT ![i] = TRUE]
  /\ UNCHANGED <<status, leaseOwner, leaseEpoch, fixerItem, fixerEpoch, crashes, expiries>>

\* Slow live fixer exceeds its TTL (bounded so finite liveness holds).
LiveLeaseExpires(i) ==
  /\ status[i] = "Failed"
  /\ leaseOwner[i] # "none"
  /\ leaseExpired[i] = FALSE
  /\ fixerItem[leaseOwner[i]] = i
  /\ expiries < MaxExpiries
  /\ leaseExpired' = [leaseExpired EXCEPT ![i] = TRUE]
  /\ expiries' = expiries + 1
  /\ UNCHANGED <<status, leaseOwner, leaseEpoch, fixerItem, fixerEpoch, crashes>>

\* Atomic Git CAS takeover: --force-with-lease=refs/mq/claimed/<i>:<expired_sha>.
StealExpired(f, i) ==
  /\ status[i] = "Failed"
  /\ leaseOwner[i] # "none"
  /\ leaseExpired[i] = TRUE
  /\ fixerItem[f] = "none"
  /\ leaseOwner' = [leaseOwner EXCEPT ![i] = f]
  /\ leaseEpoch' = [leaseEpoch EXCEPT ![i] = @ + 1]
  /\ leaseExpired' = [leaseExpired EXCEPT ![i] = FALSE]
  /\ fixerItem' = [fixerItem EXCEPT ![f] = i]
  /\ fixerEpoch' = [fixerEpoch EXCEPT ![f] = leaseEpoch[i] + 1]
  /\ UNCHANGED <<status, crashes, expiries>>

\* Fixer finishes repair (submit --replaces / retry / discard) iff its lease is still valid.
Resolve(f, i) ==
  /\ fixerItem[f] = i
  /\ status[i] = "Failed"
  /\ leaseOwner[i] = f
  /\ fixerEpoch[f] = leaseEpoch[i]
  /\ leaseExpired[i] = FALSE
  /\ status' = [status EXCEPT ![i] = "Resolved"]
  /\ leaseOwner' = [leaseOwner EXCEPT ![i] = "none"]
  /\ leaseExpired' = [leaseExpired EXCEPT ![i] = FALSE]
  /\ fixerItem' = [fixerItem EXCEPT ![f] = "none"]
  /\ fixerEpoch' = [fixerEpoch EXCEPT ![f] = 0]
  /\ UNCHANGED <<leaseEpoch, crashes, expiries>>

\* Slow fixer whose lease expired or was stolen sees CAS mismatch and aborts cleanly.
StaleFixerAborts(f) ==
  /\ fixerItem[f] # "none"
  /\ LET i == fixerItem[f] IN
       status[i] = "Resolved"
       \/ leaseOwner[i] # f
       \/ fixerEpoch[f] # leaseEpoch[i]
       \/ leaseExpired[i] = TRUE
  /\ fixerItem' = [fixerItem EXCEPT ![f] = "none"]
  /\ fixerEpoch' = [fixerEpoch EXCEPT ![f] = 0]
  /\ UNCHANGED <<status, leaseOwner, leaseEpoch, leaseExpired, crashes, expiries>>

\* Fixer dies mid-repair; its claimed ref remains dangling until TTL expires.
FixerCrash(f) ==
  /\ crashes < MaxCrashes
  /\ fixerItem[f] # "none"
  /\ fixerItem' = [fixerItem EXCEPT ![f] = "none"]
  /\ fixerEpoch' = [fixerEpoch EXCEPT ![f] = 0]
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<status, leaseOwner, leaseEpoch, leaseExpired, expiries>>

Done ==
  /\ \A i \in Items : status[i] = "Resolved"
  /\ \A f \in Fixers : fixerItem[f] = "none"
  /\ UNCHANGED vars

Progress ==
  \/ \E f \in Fixers, i \in Items : ClaimFresh(f, i) \/ StealExpired(f, i) \/ Resolve(f, i)
  \/ \E f \in Fixers : StaleFixerAborts(f)
  \/ \E i \in Items : OrphanLeaseExpires(i)

Next ==
  Progress \/ (\E f \in Fixers : FixerCrash(f)) \/ (\E i \in Items : LiveLeaseExpires(i)) \/ Done

Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

\* --- Safety Invariants ---

\* At most one fixer holds a live, non-expired lease on any quarantined item.
AtMostOneActiveFixer ==
  \A i \in Items :
    Cardinality({f \in Fixers :
      fixerItem[f] = i /\ leaseOwner[i] = f /\ fixerEpoch[f] = leaseEpoch[i] /\ ~leaseExpired[i]
    }) <= 1

\* Every resolved item has cleaned up its claim ref.
ResolvedCleansClaim ==
  \A i \in Items : status[i] = "Resolved" => leaseOwner[i] = "none"

\* --- Liveness Property ---

\* Even with fixer crashes, TTL expiry lets another fixer steal and resolve every failure.
AllFailuresEventuallyResolved ==
  <>(\A i \in Items : status[i] = "Resolved")

====
