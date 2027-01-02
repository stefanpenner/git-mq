# External Executor Protocol (`[executor] kind = "cmd"`)

`git-mq` delegates gate execution to any external sandbox (Firecracker, Kata, Docker, gVisor, or remote worker) over a stateless stdin/stdout JSON v1 protocol (`ExecutorRequestV1` -> `ExecutorResponseV1`).

Core owns batching, lock management, bisecting, quarantine error cards, and pushing passing commits to `origin/main`. The external executor never receives Git push credentials.

## Configuration & Trust Boundary

Configure `[executor]` in `.mq.toml` on your **target branch** (`main`). Because `git-mq` reads `.mq.toml` from the trusted target branch ref, candidate branches cannot weaken or replace the executor command.

```toml
[executor]
kind = "cmd"
cmd = "mq-fc-executor --config firecracker.toml"
```

| Property | Guarantee |
|---|---|
| Config source | Read strictly from trusted target branch `.mq.toml`. |
| Git credentials | Stay on the host coordinator (`drain`). Sandbox receives only `worktree`, `base_sha`, `candidate_sha`, or a host-computed diff. |
| Process isolation | Core spawns `cmd` in its own process group (`setpgid(0, 0)`) and sends `SIGTERM` then `SIGKILL` to `-pgid` on timeout. |
| Nested timeouts | Inner gate timeout: `timeout_secs` (`T`). Transport timeout (e.g. Firecracker vsock): `max(T, connect_timeout_secs) + 5s`. Outer core safety timeout: `T + 30s`. |
| Response cap | Core reads at most `64 MiB` each from `stdout` and `stderr`, and cleans up temporary capture files via RAII guards. |
| Fail-closed exit | Any non-zero exit status from the external executor command, invalid JSON, or `schema_version != 1` is treated as an infrastructure failure, never as a gate pass or clean rejection. |

## Wire Contract (`schema_version = 1`)

Core writes one `ExecutorRequestV1` JSON object to the executor's `stdin`, closes `stdin`, and reads one `ExecutorResponseV1` JSON object from `stdout`. Logs from the executor itself should go to `stderr`.

### Request (`ExecutorRequestV1` on `stdin`)

| Field | Type | Description |
|---|---|---|
| `schema_version` | `u32` | Always `1`. Executors must reject unknown versions. |
| `gate_name` | `string` | Gate name from `[[gates]]`. |
| `author_family` | optional string | Export as `MQ_AUTHOR_FAMILY`. Clear the variable when the field is absent. |
| `author_model` | optional string | Export as `MQ_AUTHOR_MODEL`. Clear the variable when the field is absent. |
| `cmd` | `string` | Shell command from `[[gates]].run`. |
| `worktree` | `string` | Path to the prepared host warm worktree at `candidate_sha`. |
| `base_sha` | `string \| null` | Target branch base commit SHA. |
| `candidate_sha` | `string \| null` | Speculative merge commit SHA under verification. |
| `timeout_secs` | `u64` | Gate timeout (`>= 1`). |
| `summary_env_key` | `string` | Environment variable name for BEP/summary output (default `MQ_SUMMARY_JSON`). |
| `summary_path` | `string` | Host path where core stores summary JSON when writing locally. |
| `workers` | `usize` | Gate worker count (`[[gates]].workers`). |
| `batch_number` | `u64` | Monotonic batch identifier (`MQ_BATCH_ID`). |
| `verify_mode` | `string` | `"full"` or `"scoped"` (`MQ_VERIFY_MODE`). |
| `targets_file` | `string \| null` | Optional host file listing target patterns (`MQ_VERIFY_TARGETS_FILE`). |
| `verify_targets` | `string[]` | Target labels resolved by `[impact]`. |
| `changed_paths` | `string[]` | Files changed between `base_sha` and `candidate_sha`. |
| `trust_tier` | `"speculative" \| "trusted_main"` | `speculative` for unlanded candidate runs; `trusted_main` for post-merge warming. |

Example request:

```json
{
  "schema_version": 1,
  "gate_name": "verify",
  "cmd": "cargo test --workspace",
  "worktree": "/repo/.worktrees/wt-slot-1",
  "base_sha": "2909e9ec12248ffc902153a276ceed75beccd988",
  "candidate_sha": "7c1f9b038102a5d1130e13aa951f33c41e1938a0",
  "timeout_secs": 300,
  "summary_env_key": "MQ_SUMMARY_JSON",
  "summary_path": "/repo/.git/mq/logs/batch-42-verify.summary.json",
  "workers": 4,
  "batch_number": 42,
  "verify_mode": "scoped",
  "targets_file": "/repo/.git/mq/logs/batch-42-verify-targets.txt",
  "verify_targets": ["//crate:tests"],
  "changed_paths": ["crate/src/lib.rs"],
  "trust_tier": "speculative"
}
```

### Response (`ExecutorResponseV1` on `stdout`)

The executor exits `0` whenever it successfully produces a valid verdict (including when the inner gate failed or timed out) and returns JSON on `stdout`:

| Field | Type | Description |
|---|---|---|
| `schema_version` | `u32` | Must be `1`. |
| `exit_code` | `i32 \| null` | Inner gate exit code (`0` = gate passed). |
| `timed_out` | `bool` | Whether the inner gate exceeded `timeout_secs`. |
| `output` | `string` | Combined `stdout + stderr` from the gate run inside the sandbox. |
| `summary_json` | `string \| null` | Raw contents written to `$MQ_SUMMARY_JSON` inside the sandbox (optional). |
| `attestation` | `object \| null` | Optional `ExecAttestation` metadata (`executor`, `vm_id`, `base_sha`, `candidate_sha`, `trust_tier`, `ac_write_blocked`). |

**Coordinator verdict rules:**
- A gate passes **only if** `schema_version == 1`, `timed_out == false`, `exit_code == Some(0)`, and any present `attestation` fields match the request (`base_sha`, `candidate_sha`, and `trust_tier`).
- If `attestation` specifies a `base_sha`, `candidate_sha`, or `trust_tier` that disagrees with `ExecutorRequestV1`, core fails closed immediately.
- If `summary_json` is present, core writes it to `summary_path` and harvests structured `failed_targets` / `passed_targets` for suspect-first bisection.

Example response:

```json
{
  "schema_version": 1,
  "exit_code": 0,
  "timed_out": false,
  "output": "test result: ok. 42 passed; 0 failed\n",
  "summary_json": null,
  "attestation": {
    "executor": "firecracker_vsock",
    "vm_id": "fc-b42-1",
    "base_sha": "2909e9ec12248ffc902153a276ceed75beccd988",
    "candidate_sha": "7c1f9b038102a5d1130e13aa951f33c41e1938a0",
    "trust_tier": "speculative",
    "ac_write_blocked": false
  }
}
```

## Speculative Cache Protection & Firecracker Example

The reference implementation in [`examples/firecracker-kvm/`](../examples/firecracker-kvm/README.md) (`mq-fc-executor` + `mq-guest-agent`) enforces:

- **No network or `.git/` in guest:** The host computes `git diff --binary <base_sha> <candidate_sha>` (failing closed if `git diff` errors) and applies it inside a `.git`-free CoW ext4 workspace via `git apply -`.
- **Streaming ActionCache write blocking:** When `trust_tier == "speculative"` and `speculative_ac_policy = "block"`, `RbeVsockProxy` inspects every read chunk plus a sliding overlap window across chunk boundaries for `ActionCache/UpdateActionResult` before forwarding upstream, shutting down both sockets on match.
- **No pipe deadlocks on large output:** `mq-guest-agent` captures gate `stdout + stderr` directly to a temporary file inside the guest workspace rather than buffering OS pipes synchronously.

## Formal Model

Safety and liveness invariants of the protocol are model-checked with TLC in [`formal/tla/ExecutorProtocol.tla`](../formal/tla/ExecutorProtocol.tla):

- `NoUnverifiedLand` — `main` never advances unless `patch_state = "ok"`, `schema_version = 1`, `~timed_out`, `exit_code = 0`, and `c_good` executed.
- `AttestationMatchesRequest` — mismatched `candidate_sha` or `trust_tier` never produces a landed or clean-rejected verdict.
- `NoSpeculativeAcPoisoning` — speculative runs cannot poison the shared ActionCache across multi-chunk or split HTTP/2 streams.
- `NoResourceLeakOnTerminal` — every terminal state tears down all VMs and vsock proxies.
- `FailClosedOnTimeout` & `EventuallyTerminates` — timeouts never land and every run terminates.

Run `./formal/verify.sh` to check all Lean 4 proofs and TLA+ models.
