------------------------ MODULE SpeculativePipeline ------------------------
(*
 * Formal TLA+ safety specification for git-mq 2-slot speculative pipelining.
 *
 * Models:
 *   - Slot A (primary drainer, sole writer to `main`) verifying Batch 1 (`slotA`)
 *     on top of `mainTip`.
 *   - Slot B (speculative lookahead worker) concurrently verifying Batch 2
 *     (`slotB`) stacked on `candA = slotA.base \o slotA.items`.
 *   - Asynchronous mutations while Slot A & Slot B run:
 *     * Concurrent cancellations of queued items (even while Slot B tests them)
 *     * Concurrent external push moving `mainTip` (stale lease invalidation)
 *     * Semantic interaction / poison commits (p2 fails alone, passes after p1)
 *
 * Safety invariants checked exhaustively by TLC:
 *   1. TargetAlwaysGreen: Every commit ever pushed to `mainHistory` passed gates
 *      on its exact parent commit and exact item sequence.
 *   2. NoCancelledItemLanded: No cancelled item is ever landed onto `main`.
 *   3. DisjointOutcomes: No item is both landed and quarantined.
 *   4. NoOrphanSpeculation: Whenever Slot A is idle, Slot B is idle.
 *   5. MainTipValid: Current main tip is always in `mainHistory`.
 *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Items

GoodTrees == {
    <<>>,
    <<"ext">>,
    <<"p1">>,
    <<"p3">>,
    <<"p1", "p2">>,
    <<"p1", "p3">>,
    <<"p3", "p1">>,
    <<"ext", "p1">>,
    <<"ext", "p3">>,
    <<"ext", "p1", "p2">>,
    <<"ext", "p1", "p3">>,
    <<"ext", "p3", "p1">>,
    <<"p1", "ext">>,
    <<"p1", "ext", "p3">>,
    <<"p1", "p2", "p3">>,
    <<"p1", "p3", "p2">>,
    <<"p3", "p1", "p2">>,
    <<"ext", "p1", "p2", "p3">>,
    <<"ext", "p1", "p3", "p2">>,
    <<"ext", "p3", "p1", "p2">>
}

IdleSlot == [active |-> FALSE, base |-> <<>>, items |-> <<>>, status |-> "IDLE"]

VARIABLES
    mainTip,
    mainHistory,
    queued,
    landed,
    quarantined,
    cancelled,
    slotA,
    slotB

vars == <<mainTip, mainHistory, queued, landed, quarantined, cancelled, slotA, slotB>>

SeqToSet(s) == { s[i] : i \in 1..Len(s) }
TreePasses(tree) == tree \in GoodTrees

Init ==
    /\ mainTip = <<>>
    /\ mainHistory = {<<>>}
    /\ queued = Items
    /\ landed = {}
    /\ quarantined = {}
    /\ cancelled = {}
    /\ slotA = IdleSlot
    /\ slotB = IdleSlot

\* User cancels any currently queued item (even while Slot B is speculatively testing it!)
CancelQueuedItem(it) ==
    /\ it \in queued
    /\ queued' = queued \ {it}
    /\ cancelled' = cancelled \cup {it}
    /\ UNCHANGED <<mainTip, mainHistory, landed, quarantined, slotA, slotB>>

\* External concurrent push moves mainTip (invalidating Slot A and Slot B leases)
ExternalPush ==
    /\ "ext" \notin SeqToSet(mainTip)
    /\ TreePasses(Append(mainTip, "ext"))
    /\ mainTip' = Append(mainTip, "ext")
    /\ mainHistory' = mainHistory \cup {Append(mainTip, "ext")}
    /\ UNCHANGED <<queued, landed, quarantined, cancelled, slotA, slotB>>

\* Slot A starts verifying a queued item
StartSlotA(it) ==
    /\ ~slotA.active
    /\ ~slotB.active
    /\ it \in queued
    /\ slotA' = [active |-> TRUE, base |-> mainTip, items |-> <<it>>, status |-> "RUNNING"]
    /\ queued' = queued \ {it}
    /\ UNCHANGED <<mainTip, mainHistory, landed, quarantined, cancelled, slotB>>

\* Slot B starts speculatively verifying a queued item stacked on Slot A's candidate tip
StartSlotB(it) ==
    /\ slotA.active
    /\ slotA.status = "RUNNING"
    /\ ~slotB.active
    /\ it \in queued
    /\ slotB' = [
           active |-> TRUE,
           base   |-> slotA.base \o slotA.items,
           items  |-> <<it>>,
           status |-> "RUNNING"
       ]
    /\ UNCHANGED <<mainTip, mainHistory, queued, landed, quarantined, cancelled, slotA>>

\* Slot A finishes gate execution
FinishSlotA ==
    /\ slotA.active
    /\ slotA.status = "RUNNING"
    /\ LET cand == slotA.base \o slotA.items IN
       slotA' = [slotA EXCEPT !.status = IF TreePasses(cand) THEN "PASSED" ELSE "FAILED"]
    /\ UNCHANGED <<mainTip, mainHistory, queued, landed, quarantined, cancelled, slotB>>

\* Slot B finishes speculative gate execution
FinishSlotB ==
    /\ slotB.active
    /\ slotB.status = "RUNNING"
    /\ LET specCand == slotB.base \o slotB.items IN
       slotB' = [slotB EXCEPT !.status = IF TreePasses(specCand) THEN "PASSED" ELSE "FAILED"]
    /\ UNCHANGED <<mainTip, mainHistory, queued, landed, quarantined, cancelled, slotA>>

\* Slot A passed & landed; Slot B is still RUNNING on the exact new tip -> promote Slot B into Slot A!
CommitSlotA_PromoteRunningSlotB ==
    /\ slotA.active
    /\ slotA.status = "PASSED"
    /\ mainTip = slotA.base
    /\ slotB.active
    /\ slotB.status = "RUNNING"
    /\ LET newTip == slotA.base \o slotA.items IN
       /\ slotB.base = newTip
       /\ SeqToSet(slotB.items) \subseteq queued
       /\ mainTip' = newTip
       /\ mainHistory' = mainHistory \cup {newTip}
       /\ landed' = landed \cup SeqToSet(slotA.items)
       /\ queued' = queued \ SeqToSet(slotB.items)
       /\ slotA' = [active |-> TRUE, base |-> slotB.base, items |-> slotB.items, status |-> "RUNNING"]
       /\ slotB' = IdleSlot
    /\ UNCHANGED <<quarantined, cancelled>>

\* Slot A passed & landed; Slot B already PASSED on exact new tip -> instant speculative hit!
CommitSlotA_InstantSpecHit ==
    /\ slotA.active
    /\ slotA.status = "PASSED"
    /\ mainTip = slotA.base
    /\ slotB.active
    /\ slotB.status = "PASSED"
    /\ LET newTip == slotA.base \o slotA.items
           specTip == newTip \o slotB.items IN
       /\ slotB.base = newTip
       /\ SeqToSet(slotB.items) \subseteq queued
       /\ mainTip' = specTip
       /\ mainHistory' = mainHistory \cup {newTip, specTip}
       /\ landed' = landed \cup SeqToSet(slotA.items) \cup SeqToSet(slotB.items)
       /\ queued' = queued \ SeqToSet(slotB.items)
       /\ slotA' = IdleSlot
       /\ slotB' = IdleSlot
    /\ UNCHANGED <<quarantined, cancelled>>

\* Slot A passed & landed; no usable Slot B -> discard Slot B cleanly
CommitSlotA_DiscardSlotB ==
    /\ slotA.active
    /\ slotA.status = "PASSED"
    /\ mainTip = slotA.base
    /\ LET newTip == slotA.base \o slotA.items IN
       /\ (~slotB.active
           \/ slotB.base /= newTip
           \/ ~(SeqToSet(slotB.items) \subseteq queued)
           \/ slotB.status = "FAILED")
       /\ mainTip' = newTip
       /\ mainHistory' = mainHistory \cup {newTip}
       /\ landed' = landed \cup SeqToSet(slotA.items)
       /\ slotA' = IdleSlot
       /\ slotB' = IdleSlot
    /\ UNCHANGED <<queued, quarantined, cancelled>>

\* Slot A hit stale lease (mainTip moved concurrently) -> requeue Slot A items and cancel Slot B!
CommitSlotA_StaleLease ==
    /\ slotA.active
    /\ slotA.status \in {"PASSED", "FAILED"}
    /\ mainTip /= slotA.base
    /\ queued' = queued \cup (SeqToSet(slotA.items) \ (landed \cup cancelled))
    /\ slotA' = IdleSlot
    /\ slotB' = IdleSlot
    /\ UNCHANGED <<mainTip, mainHistory, landed, quarantined, cancelled>>

\* Slot A failed -> quarantine Slot A item and cancel Slot B!
CommitSlotA_Fail ==
    /\ slotA.active
    /\ slotA.status = "FAILED"
    /\ mainTip = slotA.base
    /\ quarantined' = quarantined \cup SeqToSet(slotA.items)
    /\ slotA' = IdleSlot
    /\ slotB' = IdleSlot
    /\ UNCHANGED <<mainTip, mainHistory, queued, landed, cancelled>>

Next ==
    \/ \E it \in Items : CancelQueuedItem(it)
    \/ ExternalPush
    \/ \E it \in Items : StartSlotA(it)
    \/ \E it \in Items : StartSlotB(it)
    \/ FinishSlotA
    \/ FinishSlotB
    \/ CommitSlotA_PromoteRunningSlotB
    \/ CommitSlotA_InstantSpecHit
    \/ CommitSlotA_DiscardSlotB
    \/ CommitSlotA_StaleLease
    \/ CommitSlotA_Fail

Spec == Init /\ [][Next]_vars

TargetAlwaysGreen ==
    \A t \in mainHistory : TreePasses(t)

NoCancelledItemLanded ==
    landed \cap cancelled = {}

DisjointOutcomes ==
    landed \cap quarantined = {}

NoOrphanSpeculation ==
    (~slotA.active) => (~slotB.active)

MainTipValid ==
    mainTip \in mainHistory

=============================================================================
