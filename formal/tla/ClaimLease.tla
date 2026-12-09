---- MODULE ClaimLease ----
(***************************************************************************)
(* Claim/owner lease on quarantined queue items (refs/mq/claimed/<item>).  *)
(*                                                                         *)
(*  - A quarantined item starts owned by its SUBMITTER (owner window open, *)
(*    i.e. owner_expires_at in the future).                                *)
(*  - While the window is open the owner may renew it (heartbeat) and any  *)
(*    agent may take it over by explicit id (transfer). Both are CAS on    *)
(*    the claim ref, so there is always exactly one owner.                 *)
(*  - Once the window lapses the item is NEVER re-owned (no StealExpired): *)
(*    claims are refused (`owner_expired`) and the reaper turns it into    *)
(*    Cancelled (Abandoned). A new attempt is a new submission/identity.   *)
(*  - Who runs the reaper (a live waiter blocked on the item) is modeled   *)
(*    in StackOwnership.tla; here the reaper is simply fair.               *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
  Fixers,       \* Agents: submitters and would-be fixers
  Items,        \* Quarantined failure items
  Submitter,    \* [Items -> Fixers] initial (accountable) owner
  MaxCrashes,   \* Bound on fixer crash/resume cycles (finite liveness)
  MaxTransfers  \* Bound on live ownership transfers (finite liveness)

\* Example: each item submitted by a different agent.
SubmitterDef == ("x" :> "f1" @@ "y" :> "f2")

VARIABLES
  status,     \* [Items -> {"Failed", "Resolved", "Cancelled"}]
  owner,      \* [Items -> Fixers \cup {"none"}]  claim ref owner; "none" once terminal
  expired,    \* [Items -> BOOLEAN]  now >= owner_expires_at; MONOTONIC (no resurrection)
  fixerItem,  \* [Fixers -> Items \cup {"none"}]  item the fixer's live process works on
  crashes,    \* Total fixer crashes so far
  transfers   \* Total transfers so far

vars == <<status, owner, expired, fixerItem, crashes, transfers>>

Init ==
  /\ status = [i \in Items |-> "Failed"]
  /\ owner = [i \in Items |-> Submitter[i]]
  /\ expired = [i \in Items |-> FALSE]
  \* The submitter is still attached (blocked in `submit --wait`) when it fails.
  /\ fixerItem = [f \in Fixers |-> IF \E i \in Items : Submitter[i] = f
                                   THEN CHOOSE i \in Items : Submitter[i] = f
                                   ELSE "none"]
  /\ crashes = 0
  /\ transfers = 0

Live(i) == status[i] = "Failed" /\ ~expired[i]

\* Owner re-attaches to its own still-open lease (`git mq claim <id>` renew,
\* `wt renew`, `sync` in the item's worktree). Refused once expired.
Resume(f, i) ==
  /\ Live(i)
  /\ owner[i] = f
  /\ fixerItem[f] = "none"
  /\ fixerItem' = [fixerItem EXCEPT ![f] = i]
  /\ UNCHANGED <<status, owner, expired, crashes, transfers>>

\* Explicit-id transfer: CAS the claim ref from the live owner to f.
\* Refused once expired (`owner_expired`).
Transfer(f, i) ==
  /\ Live(i)
  /\ owner[i] # f
  /\ fixerItem[f] = "none"
  /\ transfers < MaxTransfers
  /\ owner' = [owner EXCEPT ![i] = f]
  /\ fixerItem' = [fixerItem EXCEPT ![f] = i]
  /\ transfers' = transfers + 1
  /\ UNCHANGED <<status, expired, crashes>>

\* Nobody heartbeats an unattended lease: its window lapses.
OrphanLeaseExpires(i) ==
  /\ Live(i)
  /\ fixerItem[owner[i]] # i
  /\ expired' = [expired EXCEPT ![i] = TRUE]
  /\ UNCHANGED <<status, owner, fixerItem, crashes, transfers>>

\* A slow, attached owner overruns its window (at most once per item, since
\* expiry is permanent -- no counter needed).
LiveLeaseExpires(i) ==
  /\ Live(i)
  /\ fixerItem[owner[i]] = i
  /\ expired' = [expired EXCEPT ![i] = TRUE]
  /\ UNCHANGED <<status, owner, fixerItem, crashes, transfers>>

\* Owner finishes (submit --replaces / cancel) iff it still owns a live lease.
Resolve(f, i) ==
  /\ fixerItem[f] = i
  /\ owner[i] = f
  /\ Live(i)
  /\ status' = [status EXCEPT ![i] = "Resolved"]
  /\ owner' = [owner EXCEPT ![i] = "none"]
  /\ fixerItem' = [fixerItem EXCEPT ![f] = "none"]
  /\ UNCHANGED <<expired, crashes, transfers>>

\* Expired owner => Abandoned/Cancelled. Never re-owned.
ReapExpired(i) ==
  /\ status[i] = "Failed"
  /\ expired[i]
  /\ status' = [status EXCEPT ![i] = "Cancelled"]
  /\ owner' = [owner EXCEPT ![i] = "none"]
  /\ UNCHANGED <<expired, fixerItem, crashes, transfers>>

\* A fixer whose lease was transferred away, expired, or settled sees the CAS
\* mismatch and aborts cleanly.
StaleFixerAborts(f) ==
  /\ fixerItem[f] # "none"
  /\ LET i == fixerItem[f] IN ~Live(i) \/ owner[i] # f
  /\ fixerItem' = [fixerItem EXCEPT ![f] = "none"]
  /\ UNCHANGED <<status, owner, expired, crashes, transfers>>

\* Fixer process dies; its claim ref stays until resumed or the window lapses.
FixerCrash(f) ==
  /\ crashes < MaxCrashes
  /\ fixerItem[f] # "none"
  /\ fixerItem' = [fixerItem EXCEPT ![f] = "none"]
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<status, owner, expired, transfers>>

Done ==
  /\ \A i \in Items : status[i] \in {"Resolved", "Cancelled"}
  /\ \A f \in Fixers : fixerItem[f] = "none"
  /\ UNCHANGED vars

Progress ==
  \/ \E f \in Fixers, i \in Items : Resume(f, i) \/ Resolve(f, i)
  \/ \E f \in Fixers : StaleFixerAborts(f)
  \/ \E i \in Items : OrphanLeaseExpires(i) \/ ReapExpired(i)

Next ==
  \/ Progress
  \/ \E f \in Fixers, i \in Items : Transfer(f, i)
  \/ \E f \in Fixers : FixerCrash(f)
  \/ \E i \in Items : LiveLeaseExpires(i)
  \/ Done

Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

\* --- Safety Invariants ---

TypeOK ==
  /\ status \in [Items -> {"Failed", "Resolved", "Cancelled"}]
  /\ owner \in [Items -> Fixers \cup {"none"}]
  /\ expired \in [Items -> BOOLEAN]
  /\ fixerItem \in [Fixers -> Items \cup {"none"}]

\* At most one fixer holds a live, non-expired lease on any quarantined item.
AtMostOneActiveFixer ==
  \A i \in Items :
    Cardinality({f \in Fixers : fixerItem[f] = i /\ owner[i] = f /\ Live(i)}) <= 1

\* Every quarantined item has exactly one accountable owner; settled items
\* have cleaned up their claim ref.
FailedIsOwned ==
  \A i \in Items : (status[i] = "Failed") <=> (owner[i] # "none")

\* An expired item is never Resolved by a (re-)owner.
ExpiredNeverResolved ==
  \A i \in Items : expired[i] => status[i] # "Resolved"

\* --- Action property: no resurrection ---

\* Once expired: stays expired, keeps its (dead) owner until reaped, and can
\* only move Failed -> Cancelled.
NoResurrection ==
  [][\A i \in Items :
       expired[i] =>
         /\ expired'[i]
         /\ status'[i] \in {status[i], "Cancelled"}
         /\ (owner'[i] = owner[i] \/ status'[i] = "Cancelled")]_vars

\* --- Liveness ---

AllFailuresEventuallySettled ==
  <>(\A i \in Items : status[i] \in {"Resolved", "Cancelled"})

ExpiredEventuallyCancelled ==
  \A i \in Items : (status[i] = "Failed" /\ expired[i]) ~> (status[i] = "Cancelled")

====
