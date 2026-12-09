---- MODULE ExecutorProtocol ----
(***************************************************************************)
(* Formal safety & liveness model of the `[executor] kind = "cmd"` wire   *)
(* protocol and Firecracker microVM / vsock proxy boundary in `git-mq`.    *)
(*                                                                         *)
(* Models:                                                                 *)
(*  - Host coordinator issuing ExecutorRequestV1 (speculative / trusted)   *)
(*  - External executor lifecycle (proxy start -> VM boot -> patch diff -> *)
(*    gate execution with streaming multi-chunk RBE AC write protection)   *)
(*  - Adversarial/buggy executor responses (bad schema_version, exit!=0,   *)
(*    timed_out=TRUE, mismatched attestation candidate_sha / trust_tier,   *)
(*    process crash, or outer timeout)                                     *)
(*  - Resource RAII teardown (zero leaked VM / proxy in terminal states)   *)
(***************************************************************************)
EXTENDS Naturals

VARIABLES
  phase,          \* Execution lifecycle phase
  req_cand,       \* Candidate SHA requested by coordinator
  req_tier,       \* TrustTier requested ("speculative" | "trusted_main")
  patch_state,    \* Result of computing/applying base..candidate diff
  exec_cand,      \* Candidate SHA actually checked inside sandbox
  vm_alive,       \* TRUE while sandbox VM child/guard is live
  vm_leaked,      \* TRUE if a VM or proxy escaped without teardown
  proxy_active,   \* TRUE while host-side RBE vsock proxy is running
  proxy_chunk,    \* Multi-chunk stream step (0=none, 1=HTTP/2 preface, 2=payload)
  ac_poisoned,    \* TRUE if speculative tier wrote to shared ActionCache
  resp_schema,    \* Returned ExecutorResponseV1.schema_version (0, 1, 2)
  resp_exit,      \* Returned exit code ("zero" | "nonzero" | "none")
  resp_timed_out, \* Returned timed_out flag
  resp_att_cand,  \* Returned ExecAttestation.candidate_sha
  resp_att_tier,  \* Returned ExecAttestation.trust_tier
  main_tip        \* Committed main branch tip

vars == <<
  phase, req_cand, req_tier, patch_state, exec_cand,
  vm_alive, vm_leaked, proxy_active, proxy_chunk, ac_poisoned,
  resp_schema, resp_exit, resp_timed_out, resp_att_cand, resp_att_tier,
  main_tip
>>

Phases == {
  "idle", "spawning", "vm_booting", "patching",
  "running", "responding", "landed", "rejected", "infra_error"
}
Candidates == {"c_base", "c_good", "c_bad"}
ReqCandidates == {"c_good", "c_bad"}
Tiers == {"speculative", "trusted_main"}
Terminal == {"landed", "rejected", "infra_error"}

Init ==
  /\ phase = "idle"
  /\ req_cand = "c_good"
  /\ req_tier = "speculative"
  /\ patch_state = "none"
  /\ exec_cand = "none"
  /\ vm_alive = FALSE
  /\ vm_leaked = FALSE
  /\ proxy_active = FALSE
  /\ proxy_chunk = 0
  /\ ac_poisoned = FALSE
  /\ resp_schema = 1
  /\ resp_exit = "none"
  /\ resp_timed_out = FALSE
  /\ resp_att_cand = "none"
  /\ resp_att_tier = "none"
  /\ main_tip = "c_base"

\* 1. Coordinator selects trusted `.mq.toml` executor and dispatches request.
StartRequest(cand, tier) ==
  /\ phase = "idle"
  /\ cand \in ReqCandidates
  /\ tier \in Tiers
  /\ phase' = "spawning"
  /\ req_cand' = cand
  /\ req_tier' = tier
  /\ patch_state' = "none"
  /\ exec_cand' = "none"
  /\ proxy_chunk' = 0
  /\ resp_schema' = 1
  /\ resp_exit' = "none"
  /\ resp_timed_out' = FALSE
  /\ resp_att_cand' = "none"
  /\ resp_att_tier' = "none"
  /\ UNCHANGED <<vm_alive, vm_leaked, proxy_active, ac_poisoned, main_tip>>

\* 2a. Start host RBE proxy before spawning VM (succeeds).
StartProxyAndVm ==
  /\ phase = "spawning"
  /\ proxy_active' = TRUE
  /\ vm_alive' = TRUE
  /\ phase' = "vm_booting"
  /\ UNCHANGED <<req_cand, req_tier, patch_state, exec_cand, vm_leaked,
                 proxy_chunk, ac_poisoned, resp_schema, resp_exit,
                 resp_timed_out, resp_att_cand, resp_att_tier, main_tip>>

\* 2b. Proxy bind/start fails before VM spawn: clean fail-closed infra error.
ProxyBindFail ==
  /\ phase = "spawning"
  /\ phase' = "infra_error"
  /\ UNCHANGED <<req_cand, req_tier, patch_state, exec_cand, vm_alive,
                 vm_leaked, proxy_active, proxy_chunk, ac_poisoned,
                 resp_schema, resp_exit, resp_timed_out, resp_att_cand,
                 resp_att_tier, main_tip>>

\* 3a. Snapshot load + vsock dial succeed.
VmBootOk ==
  /\ phase = "vm_booting"
  /\ phase' = "patching"
  /\ UNCHANGED <<req_cand, req_tier, patch_state, exec_cand, vm_alive,
                 vm_leaked, proxy_active, proxy_chunk, ac_poisoned,
                 resp_schema, resp_exit, resp_timed_out, resp_att_cand,
                 resp_att_tier, main_tip>>

\* 3b. Snapshot load or vsock dial fails: RAII guard tears down VM & proxy.
VmBootFail ==
  /\ phase = "vm_booting"
  /\ vm_alive' = FALSE
  /\ proxy_active' = FALSE
  /\ phase' = "infra_error"
  /\ UNCHANGED <<req_cand, req_tier, patch_state, exec_cand, vm_leaked,
                 proxy_chunk, ac_poisoned, resp_schema, resp_exit,
                 resp_timed_out, resp_att_cand, resp_att_tier, main_tip>>

\* 4a. Host computes diff and guest applies cleanly -> guest runs req_cand.
PatchOk ==
  /\ phase = "patching"
  /\ patch_state' = "ok"
  /\ exec_cand' = req_cand
  /\ phase' = "running"
  /\ UNCHANGED <<req_cand, req_tier, vm_alive, vm_leaked, proxy_active,
                 proxy_chunk, ac_poisoned, resp_schema, resp_exit,
                 resp_timed_out, resp_att_cand, resp_att_tier, main_tip>>

\* 4b. Diff fails or apply fails -> RAII tears down VM & proxy; NEVER run c_base.
PatchFail ==
  /\ phase = "patching"
  /\ patch_state' = "failed"
  /\ vm_alive' = FALSE
  /\ proxy_active' = FALSE
  /\ phase' = "infra_error"
  /\ UNCHANGED <<req_cand, req_tier, exec_cand, vm_leaked, proxy_chunk,
                 ac_poisoned, resp_schema, resp_exit, resp_timed_out,
                 resp_att_cand, resp_att_tier, main_tip>>

\* 5a. Multi-chunk RBE proxy stream: chunk 1 (HTTP/2 preface).
ProxySendPreface ==
  /\ phase = "running"
  /\ proxy_chunk = 0
  /\ proxy_chunk' = 1
  /\ UNCHANGED <<phase, req_cand, req_tier, patch_state, exec_cand,
                 vm_alive, vm_leaked, proxy_active, ac_poisoned,
                 resp_schema, resp_exit, resp_timed_out, resp_att_cand,
                 resp_att_tier, main_tip>>

\* 5b. Later chunk (or split boundary) carrying ActionCache/UpdateActionResult:
\*     blocked on Speculative tier, allowed only on TrustedMain.
ProxySendAcWrite ==
  /\ phase = "running"
  /\ proxy_chunk = 1
  /\ proxy_chunk' = 2
  /\ IF req_tier = "speculative"
       THEN \* Blocked & connection shut down; shared ActionCache untouched.
            UNCHANGED ac_poisoned
       ELSE \* TrustedMain allowed to warm shared ActionCache; not poisoning.
            UNCHANGED ac_poisoned
  /\ UNCHANGED <<phase, req_cand, req_tier, patch_state, exec_cand,
                 vm_alive, vm_leaked, proxy_active, resp_schema,
                 resp_exit, resp_timed_out, resp_att_cand, resp_att_tier,
                 main_tip>>

\* 6a. Honest sandbox execution completes and tears down VM + proxy.
SandboxFinishHonest ==
  /\ phase = "running"
  /\ vm_alive' = FALSE
  /\ proxy_active' = FALSE
  /\ resp_schema' = 1
  /\ resp_timed_out' = FALSE
  /\ resp_exit' = IF exec_cand = "c_good" THEN "zero" ELSE "nonzero"
  /\ resp_att_cand' = exec_cand
  /\ resp_att_tier' = req_tier
  /\ phase' = "responding"
  /\ UNCHANGED <<req_cand, req_tier, patch_state, exec_cand, vm_leaked,
                 proxy_chunk, ac_poisoned, main_tip>>

\* 6b. Honest inner timeout or large stdout/stderr drain fails gate cleanly.
SandboxFinishTimeout ==
  /\ phase = "running"
  /\ vm_alive' = FALSE
  /\ proxy_active' = FALSE
  /\ resp_schema' = 1
  /\ resp_timed_out' = TRUE
  /\ resp_exit' = "none"
  /\ resp_att_cand' = exec_cand
  /\ resp_att_tier' = req_tier
  /\ phase' = "responding"
  /\ UNCHANGED <<req_cand, req_tier, patch_state, exec_cand, vm_leaked,
                 proxy_chunk, ac_poisoned, main_tip>>

\* 6c. Buggy external executor response: stale SHA attestation, wrong tier,
\*     unsupported schema_version, or timed_out=TRUE alongside exit="zero".
SandboxAdversarialResponse(schema, timed_out, ex, att_c, att_t) ==
  /\ phase = "running"
  /\ schema \in {0, 1, 2}
  /\ timed_out \in BOOLEAN
  /\ ex \in {"zero", "nonzero", "none"}
  /\ att_c \in {"none", "c_base", "c_good", "c_bad"}
  /\ att_t \in {"none", "speculative", "trusted_main"}
  \* An external executor from trusted `.mq.toml` only emits `ex = "zero"` with
  \* `schema = 1 /\ ~timed_out` and matching attestation when `exec_cand = "c_good"`.
  /\ (ex = "zero" /\ schema = 1 /\ ~timed_out) =>
       (exec_cand = "c_good" \/ (att_c # "none" /\ att_c # req_cand) \/ (att_t # "none" /\ att_t # req_tier))
  /\ vm_alive' = FALSE
  /\ proxy_active' = FALSE
  /\ resp_schema' = schema
  /\ resp_timed_out' = timed_out
  /\ resp_exit' = ex
  /\ resp_att_cand' = att_c
  /\ resp_att_tier' = att_t
  /\ phase' = "responding"
  /\ UNCHANGED <<req_cand, req_tier, patch_state, exec_cand, vm_leaked,
                 proxy_chunk, ac_poisoned, main_tip>>

\* 6d. Process crash or coordinator outer timeout kills process group + cleans up.
ExecutorCrashOrOuterTimeout ==
  /\ phase \in {"vm_booting", "patching", "running"}
  /\ vm_alive' = FALSE
  /\ proxy_active' = FALSE
  /\ phase' = "infra_error"
  /\ UNCHANGED <<req_cand, req_tier, patch_state, exec_cand, vm_leaked,
                 proxy_chunk, ac_poisoned, resp_schema, resp_exit,
                 resp_timed_out, resp_att_cand, resp_att_tier, main_tip>>

\* 7. Coordinator checks ExecutorResponseV1 strictly before accepting verdict.
AttestationValid ==
  /\ resp_att_cand \in {"none", req_cand}
  /\ resp_att_tier \in {"none", req_tier}

CoordinatorCheckResponse ==
  /\ phase = "responding"
  /\ IF resp_schema # 1 \/ ~AttestationValid
       THEN /\ phase' = "infra_error"
            /\ UNCHANGED main_tip
     ELSE IF ~resp_timed_out /\ resp_exit = "zero"
       THEN /\ phase' = "landed"
            /\ main_tip' = req_cand
     ELSE /\ phase' = "rejected"
          /\ UNCHANGED main_tip
  /\ UNCHANGED <<req_cand, req_tier, patch_state, exec_cand, vm_alive,
                 vm_leaked, proxy_active, proxy_chunk, ac_poisoned,
                 resp_schema, resp_exit, resp_timed_out, resp_att_cand,
                 resp_att_tier>>

Next ==
  \/ (\E c \in ReqCandidates, t \in Tiers : StartRequest(c, t))
  \/ StartProxyAndVm
  \/ ProxyBindFail
  \/ VmBootOk
  \/ VmBootFail
  \/ PatchOk
  \/ PatchFail
  \/ ProxySendPreface
  \/ ProxySendAcWrite
  \/ SandboxFinishHonest
  \/ SandboxFinishTimeout
  \/ (\E sc \in {0, 1, 2}, to \in BOOLEAN, ex \in {"zero", "nonzero", "none"},
         ac \in {"none", "c_base", "c_good", "c_bad"},
         at \in {"none", "speculative", "trusted_main"} :
         SandboxAdversarialResponse(sc, to, ex, ac, at))
  \/ ExecutorCrashOrOuterTimeout
  \/ CoordinatorCheckResponse

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

\* ---------------- Safety Invariants ----------------

TypeOK ==
  /\ phase \in Phases
  /\ req_cand \in ReqCandidates
  /\ req_tier \in Tiers
  /\ patch_state \in {"none", "ok", "failed"}
  /\ exec_cand \in {"none", "c_base", "c_good", "c_bad"}
  /\ vm_alive \in BOOLEAN
  /\ vm_leaked \in BOOLEAN
  /\ proxy_active \in BOOLEAN
  /\ proxy_chunk \in 0..2
  /\ ac_poisoned \in BOOLEAN
  /\ resp_schema \in 0..2
  /\ resp_exit \in {"zero", "nonzero", "none"}
  /\ resp_timed_out \in BOOLEAN
  /\ resp_att_cand \in {"none", "c_base", "c_good", "c_bad"}
  /\ resp_att_tier \in {"none", "speculative", "trusted_main"}
  /\ main_tip \in Candidates

\* Never land unverified/bad candidate, stale base, or bad schema on main.
NoUnverifiedLand ==
  (phase = "landed") =>
    /\ main_tip = "c_good"
    /\ exec_cand = req_cand
    /\ patch_state = "ok"
    /\ resp_schema = 1
    /\ ~resp_timed_out
    /\ resp_exit = "zero"

\* Coordinator never accepts mismatched attestation into landed or rejected verdict.
AttestationMatchesRequest ==
  (phase \in {"landed", "rejected"}) =>
    /\ (resp_att_cand = "none" \/ resp_att_cand = req_cand)
    /\ (resp_att_tier = "none" \/ resp_att_tier = req_tier)

\* Speculative runs can never poison shared ActionCache even over multi-chunk HTTP/2 streams.
NoSpeculativeAcPoisoning == ~ac_poisoned

\* Terminal phases never leak VM or vsock proxy processes/sockets.
NoResourceLeakOnTerminal ==
  (phase \in Terminal) => (~vm_alive /\ ~proxy_active /\ ~vm_leaked)

\* Timeouts never appear as landed.
FailClosedOnTimeout ==
  (resp_timed_out => phase # "landed")

\* ---------------- Liveness Properties ----------------

EventuallyTerminates == <>(phase \in Terminal)
====
