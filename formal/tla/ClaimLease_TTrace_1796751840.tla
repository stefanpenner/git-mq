---- MODULE ClaimLease_TTrace_1796751840 ----
EXTENDS Sequences, TLCExt, Toolbox, ClaimLease, Naturals, TLC

_expression ==
    LET ClaimLease_TEExpression == INSTANCE ClaimLease_TEExpression
    IN ClaimLease_TEExpression!expression
----

_trace ==
    LET ClaimLease_TETrace == INSTANCE ClaimLease_TETrace
    IN ClaimLease_TETrace!trace
----

_inv ==
    ~(
        TLCGet("level") = Len(_TETrace)
        /\
        fixerEpoch = ([f1 |-> 0, f2 |-> 0])
        /\
        leaseExpired = ([x |-> FALSE, y |-> FALSE])
        /\
        fixerItem = ([f1 |-> "none", f2 |-> "none"])
        /\
        leaseEpoch = ([x |-> 1, y |-> 3])
        /\
        crashes = (1)
        /\
        leaseOwner = ([x |-> "none", y |-> "f1"])
        /\
        status = ([x |-> "Resolved", y |-> "Failed"])
        /\
        expiries = (2)
    )
----

_init ==
    /\ fixerItem = _TETrace[1].fixerItem
    /\ leaseEpoch = _TETrace[1].leaseEpoch
    /\ fixerEpoch = _TETrace[1].fixerEpoch
    /\ leaseOwner = _TETrace[1].leaseOwner
    /\ leaseExpired = _TETrace[1].leaseExpired
    /\ crashes = _TETrace[1].crashes
    /\ status = _TETrace[1].status
    /\ expiries = _TETrace[1].expiries
----

_next ==
    /\ \E i,j \in DOMAIN _TETrace:
        /\ \/ /\ j = i + 1
              /\ i = TLCGet("level")
        /\ fixerItem  = _TETrace[i].fixerItem
        /\ fixerItem' = _TETrace[j].fixerItem
        /\ leaseEpoch  = _TETrace[i].leaseEpoch
        /\ leaseEpoch' = _TETrace[j].leaseEpoch
        /\ fixerEpoch  = _TETrace[i].fixerEpoch
        /\ fixerEpoch' = _TETrace[j].fixerEpoch
        /\ leaseOwner  = _TETrace[i].leaseOwner
        /\ leaseOwner' = _TETrace[j].leaseOwner
        /\ leaseExpired  = _TETrace[i].leaseExpired
        /\ leaseExpired' = _TETrace[j].leaseExpired
        /\ crashes  = _TETrace[i].crashes
        /\ crashes' = _TETrace[j].crashes
        /\ status  = _TETrace[i].status
        /\ status' = _TETrace[j].status
        /\ expiries  = _TETrace[i].expiries
        /\ expiries' = _TETrace[j].expiries

\* Uncomment the ASSUME below to write the states of the error trace
\* to the given file in Json format. Note that you can pass any tuple
\* to `JsonSerialize`. For example, a sub-sequence of _TETrace.
    \* ASSUME
    \*     LET J == INSTANCE Json
    \*         IN J!JsonSerialize("ClaimLease_TTrace_1796751840.json", _TETrace)

=============================================================================

 Note that you can extract this module `ClaimLease_TEExpression`
  to a dedicated file to reuse `expression` (the module in the 
  dedicated `ClaimLease_TEExpression.tla` file takes precedence 
  over the module `ClaimLease_TEExpression` below).

---- MODULE ClaimLease_TEExpression ----
EXTENDS Sequences, TLCExt, Toolbox, ClaimLease, Naturals, TLC

expression == 
    [
        \* To hide variables of the `ClaimLease` spec from the error trace,
        \* remove the variables below.  The trace will be written in the order
        \* of the fields of this record.
        fixerItem |-> fixerItem
        ,leaseEpoch |-> leaseEpoch
        ,fixerEpoch |-> fixerEpoch
        ,leaseOwner |-> leaseOwner
        ,leaseExpired |-> leaseExpired
        ,crashes |-> crashes
        ,status |-> status
        ,expiries |-> expiries
        
        \* Put additional constant-, state-, and action-level expressions here:
        \* ,_stateNumber |-> _TEPosition
        \* ,_fixerItemUnchanged |-> fixerItem = fixerItem'
        
        \* Format the `fixerItem` variable as Json value.
        \* ,_fixerItemJson |->
        \*     LET J == INSTANCE Json
        \*     IN J!ToJson(fixerItem)
        
        \* Lastly, you may build expressions over arbitrary sets of states by
        \* leveraging the _TETrace operator.  For example, this is how to
        \* count the number of times a spec variable changed up to the current
        \* state in the trace.
        \* ,_fixerItemModCount |->
        \*     LET F[s \in DOMAIN _TETrace] ==
        \*         IF s = 1 THEN 0
        \*         ELSE IF _TETrace[s].fixerItem # _TETrace[s-1].fixerItem
        \*             THEN 1 + F[s-1] ELSE F[s-1]
        \*     IN F[_TEPosition - 1]
    ]

=============================================================================



Parsing and semantic processing can take forever if the trace below is long.
 In this case, it is advised to uncomment the module below to deserialize the
 trace from a generated binary file.

\*
\*---- MODULE ClaimLease_TETrace ----
\*EXTENDS IOUtils, ClaimLease, TLC
\*
\*trace == IODeserialize("ClaimLease_TTrace_1796751840.bin", TRUE)
\*
\*=============================================================================
\*

---- MODULE ClaimLease_TETrace ----
EXTENDS ClaimLease, TLC

trace == 
    <<
    ([fixerEpoch |-> [f1 |-> 0, f2 |-> 0],leaseExpired |-> [x |-> FALSE, y |-> FALSE],fixerItem |-> [f1 |-> "none", f2 |-> "none"],leaseEpoch |-> [x |-> 0, y |-> 0],crashes |-> 0,leaseOwner |-> [x |-> "none", y |-> "none"],status |-> [x |-> "Failed", y |-> "Failed"],expiries |-> 0]),
    ([fixerEpoch |-> [f1 |-> 0, f2 |-> 1],leaseExpired |-> [x |-> FALSE, y |-> FALSE],fixerItem |-> [f1 |-> "none", f2 |-> "x"],leaseEpoch |-> [x |-> 1, y |-> 0],crashes |-> 0,leaseOwner |-> [x |-> "f2", y |-> "none"],status |-> [x |-> "Failed", y |-> "Failed"],expiries |-> 0]),
    ([fixerEpoch |-> [f1 |-> 1, f2 |-> 1],leaseExpired |-> [x |-> FALSE, y |-> FALSE],fixerItem |-> [f1 |-> "y", f2 |-> "x"],leaseEpoch |-> [x |-> 1, y |-> 1],crashes |-> 0,leaseOwner |-> [x |-> "f2", y |-> "f1"],status |-> [x |-> "Failed", y |-> "Failed"],expiries |-> 0]),
    ([fixerEpoch |-> [f1 |-> 1, f2 |-> 0],leaseExpired |-> [x |-> FALSE, y |-> FALSE],fixerItem |-> [f1 |-> "y", f2 |-> "none"],leaseEpoch |-> [x |-> 1, y |-> 1],crashes |-> 0,leaseOwner |-> [x |-> "none", y |-> "f1"],status |-> [x |-> "Resolved", y |-> "Failed"],expiries |-> 0]),
    ([fixerEpoch |-> [f1 |-> 1, f2 |-> 0],leaseExpired |-> [x |-> FALSE, y |-> TRUE],fixerItem |-> [f1 |-> "y", f2 |-> "none"],leaseEpoch |-> [x |-> 1, y |-> 1],crashes |-> 0,leaseOwner |-> [x |-> "none", y |-> "f1"],status |-> [x |-> "Resolved", y |-> "Failed"],expiries |-> 1]),
    ([fixerEpoch |-> [f1 |-> 1, f2 |-> 2],leaseExpired |-> [x |-> FALSE, y |-> FALSE],fixerItem |-> [f1 |-> "y", f2 |-> "y"],leaseEpoch |-> [x |-> 1, y |-> 2],crashes |-> 0,leaseOwner |-> [x |-> "none", y |-> "f2"],status |-> [x |-> "Resolved", y |-> "Failed"],expiries |-> 1]),
    ([fixerEpoch |-> [f1 |-> 0, f2 |-> 2],leaseExpired |-> [x |-> FALSE, y |-> FALSE],fixerItem |-> [f1 |-> "none", f2 |-> "y"],leaseEpoch |-> [x |-> 1, y |-> 2],crashes |-> 0,leaseOwner |-> [x |-> "none", y |-> "f2"],status |-> [x |-> "Resolved", y |-> "Failed"],expiries |-> 1]),
    ([fixerEpoch |-> [f1 |-> 0, f2 |-> 2],leaseExpired |-> [x |-> FALSE, y |-> TRUE],fixerItem |-> [f1 |-> "none", f2 |-> "y"],leaseEpoch |-> [x |-> 1, y |-> 2],crashes |-> 0,leaseOwner |-> [x |-> "none", y |-> "f2"],status |-> [x |-> "Resolved", y |-> "Failed"],expiries |-> 2]),
    ([fixerEpoch |-> [f1 |-> 0, f2 |-> 0],leaseExpired |-> [x |-> FALSE, y |-> TRUE],fixerItem |-> [f1 |-> "none", f2 |-> "none"],leaseEpoch |-> [x |-> 1, y |-> 2],crashes |-> 0,leaseOwner |-> [x |-> "none", y |-> "f2"],status |-> [x |-> "Resolved", y |-> "Failed"],expiries |-> 2]),
    ([fixerEpoch |-> [f1 |-> 3, f2 |-> 0],leaseExpired |-> [x |-> FALSE, y |-> FALSE],fixerItem |-> [f1 |-> "y", f2 |-> "none"],leaseEpoch |-> [x |-> 1, y |-> 3],crashes |-> 0,leaseOwner |-> [x |-> "none", y |-> "f1"],status |-> [x |-> "Resolved", y |-> "Failed"],expiries |-> 2]),
    ([fixerEpoch |-> [f1 |-> 0, f2 |-> 0],leaseExpired |-> [x |-> FALSE, y |-> FALSE],fixerItem |-> [f1 |-> "none", f2 |-> "none"],leaseEpoch |-> [x |-> 1, y |-> 3],crashes |-> 1,leaseOwner |-> [x |-> "none", y |-> "f1"],status |-> [x |-> "Resolved", y |-> "Failed"],expiries |-> 2])
    >>
----


=============================================================================

---- CONFIG ClaimLease_TTrace_1796751840 ----
CONSTANTS
    Fixers = { "f1" , "f2" }
    Items = { "x" , "y" }
    MaxCrashes = 1
    MaxExpiries = 2

INVARIANT
    _inv

CHECK_DEADLOCK
    \* CHECK_DEADLOCK off because of PROPERTY or INVARIANT above.
    FALSE

INIT
    _init

NEXT
    _next

CONSTANT
    _TETrace <- _trace

ALIAS
    _expression
=============================================================================
\* Generated on Tue Dec 08 10:44:01 MST 2026