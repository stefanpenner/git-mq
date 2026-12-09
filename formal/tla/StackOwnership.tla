---- MODULE StackOwnership ----
(***************************************************************************)
(* Submitter accountability for stacked merge-queue items.                 *)
(*                                                                         *)
(* World:                                                                  *)
(*  - Every item has exactly one accountable owner: its submitter, alive   *)
(*    while it holds its lease (blocked in `submit --wait`, or fixing with *)
(*    a heartbeat). Owners can die; they never come back (a new agent      *)
(*    makes a new submission = a new model instance).                      *)
(*  - The queue (drain) only verifies Ready items. It owns no timers.      *)
(*  - Descendants HOLD (stay Queued, "blocked") while an ancestor is       *)
(*    unlanded: no DepFailed, no retry, no restack after a parent fix.     *)
(*  - Non-landed terminal states and who owns them:                        *)
(*      F (quarantined): its submitter must Fix or Abandon.                *)
(*      F with a dead submitter: Reaped -> C by any live *waiter* that is  *)
(*        blocked on it (their wait loop does the reaping).                *)
(*      C (cancelled): final; cascades to unlanded descendants, whose own  *)
(*        submitters receive it as their answer (parent_cancelled).        *)
(*  - Progress is owed only to live waiters: nobody alive cares about an   *)
(*    item => no actor is obliged to touch it (and none needs to exist).   *)
(*                                                                         *)
(* Batching/bisect abstracted to per-item verdicts (see MergeQueue.tla).   *)
(* SF(VerifyPass): a fix that keeps being retried eventually passes; an    *)
(* owner that wants an attempt cap enforces it by Abandoning.              *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS N, Shape   \* Shape: "chain" (s after s-1) or "tree" (s after s \div 2)

ASSUME N \in Nat \ {0} /\ Shape \in {"chain", "tree"}

S == 1..N
Parent(s) == IF Shape = "chain" THEN s - 1 ELSE s \div 2   \* 0 = targets main

RECURSIVE AncOrSelf(_)
AncOrSelf(t) == IF Parent(t) = 0 THEN {t} ELSE {t} \cup AncOrSelf(Parent(t))

VARIABLES
  st,     \* [S -> {"Q","L","F","C"}] queued, landed, quarantined, cancelled
  alive   \* [S -> BOOLEAN] submitter still holds its lease. Released on
          \*   L or C (the answer is delivered, `--wait` exits), so
          \*   alive[s] => st[s] \in {"Q","F"}; this halves the state space.

vars == <<st, alive>>

Init ==
  /\ st = [s \in S |-> "Q"]
  /\ alive = [s \in S |-> TRUE]

ParentLanded(s) == IF Parent(s) = 0 THEN TRUE ELSE st[Parent(s)] = "L"
Ready(s) == st[s] = "Q" /\ ParentLanded(s)

\* Some live submitter is waiting on s: its own, or a blocked descendant's.
Watched(s) ==
  \E t \in S : s \in AncOrSelf(t) /\ alive[t] /\ st[t] \in {"Q", "F"}

\* Cancel s and every unlanded descendant; their waiters get the answer.
Doomed(s, t) == s \in AncOrSelf(t) /\ st[t] # "L"
CancelFrom(s) ==
  /\ st' = [t \in S |-> IF Doomed(s, t) THEN "C" ELSE st[t]]
  /\ alive' = [t \in S |-> IF Doomed(s, t) THEN FALSE ELSE alive[t]]

\* ---- Queue (drain) ----
VerifyPass(s) ==
  /\ Ready(s)
  /\ st' = [st EXCEPT ![s] = "L"]
  /\ alive' = [alive EXCEPT ![s] = FALSE]
VerifyFail(s) == Ready(s) /\ st' = [st EXCEPT ![s] = "F"] /\ UNCHANGED alive

\* ---- Submitter (accountable owner) ----
Fix(s) ==                                  \* git mq submit --replaces <id> --wait
  /\ alive[s] /\ st[s] = "F"
  /\ st' = [st EXCEPT ![s] = "Q"]
  /\ UNCHANGED alive

Abandon(s) ==                              \* git mq cancel <id> (incl. attempt cap)
  /\ alive[s] /\ st[s] = "F"
  /\ CancelFrom(s)

Withdraw(s) ==                             \* optional: cancel while still queued
  /\ alive[s] /\ st[s] = "Q"
  /\ CancelFrom(s)

\* ---- Environment ----
Die(s) ==                                  \* lease expires / process gone
  /\ alive[s]
  /\ alive' = [alive EXCEPT ![s] = FALSE]
  /\ UNCHANGED st

\* ---- Any live waiter blocked behind s (wait-loop tick) ----
Reap(s) ==
  /\ st[s] = "F" /\ ~alive[s]
  /\ CancelFrom(s)

Next ==
  \E s \in S :
    \/ VerifyPass(s) \/ VerifyFail(s)
    \/ Fix(s) \/ Abandon(s) \/ Withdraw(s)
    \/ Die(s)
    \/ Reap(s)

\* Fairness is granted only where a live actor exists to provide it.
Fairness ==
  \A s \in S :
    /\ WF_vars(Watched(s) /\ (VerifyPass(s) \/ VerifyFail(s)))  \* waiter keeps a drain running
    /\ SF_vars(Watched(s) /\ VerifyPass(s))                     \* fixes eventually work
    /\ WF_vars(Fix(s) \/ Abandon(s))                            \* accountability contract
    /\ WF_vars(Watched(s) /\ Reap(s))                           \* blocked waiter reaps

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---------------- Safety ----------------

TypeOK ==
  /\ st \in [S -> {"Q", "L", "F", "C"}]
  /\ alive \in [S -> BOOLEAN]

AliveMeansPending == \A s \in S : alive[s] => st[s] \in {"Q", "F"}

\* Target never contains a child without its parent.
LandedPrefix ==
  \A s \in S : st[s] = "L" => ParentLanded(s)

\* Every quarantined item someone is waiting on has an actor able to move
\* it right now: its owner (Fix/Abandon) or, if the owner is gone, a waiter
\* (Reap). This is "all terminal states have an owner" as a state predicate.
FailuresOwned ==
  \A s \in S : (st[s] = "F" /\ Watched(s)) =>
    (ENABLED (Fix(s) \/ Abandon(s)) \/ ENABLED Reap(s))

\* ---------------- Liveness ----------------

\* A live waiter always gets an answer (L, F or C) or dies trying.
WaitersAnswered ==
  \A s \in S : (alive[s] /\ st[s] = "Q") ~> (st[s] # "Q" \/ ~alive[s])

\* Nothing anyone alive is waiting on stays unresolved forever.
Settled ==
  \A s \in S : st[s] \in {"L", "C"} \/ ~Watched(s)
EventuallySettled == <>[]Settled

\* Throughput: if nobody dies or gives up, the whole stack lands with no
\* resubmission/restack by descendants.
AllLandIfNobodyQuits ==
  ([](\A s \in S : st[s] # "C" /\ (st[s] \in {"Q", "F"} => alive[s])))
    => <>[](\A s \in S : st[s] = "L")

====
