# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Local PRs, stacked worktrees, and a merge queue stored in Git refs.

Cloud PR queues take minutes per branch, burn CI credits, and force coding agents to poll logs when dozens of branches land in a day. `git-mq` verifies speculative batches on one local worktree and only pushes passing commits to `origin/main`:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/flow-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/flow-light.svg">
  <img alt="git-mq local workflow: parallel or stacked agent worktrees submit to /repo/.git inside a local host running git-mq drain and one warm worktree with optional remote build cluster and cache; passing batches push verified origin/main and clean worktrees, failures auto-bisect into <= 2 KB error cards for submit --replaces" src="docs/flow-light.svg" width="1060">
</picture>

Local queue overhead is **~37–106 ms per commit** across `4–64` branch batches ([benchmark](examples/bench.rs)), so throughput is limited by your verification gate:

| Gate profile | Typical gate time | `git-mq` (`16`-branch batch) | Serialized 1-by-1 |
|---|---:|---:|---:|
| **Warm RBE cache hit** | `2–3 s` | **~20,000+ / hr** | `1,200–1,800 / hr` |
| **Incremental test** | `15 s` | **~3,650 / hr** | `240 / hr` |
| **1–2 min build** | `60–120 s` | **~475–950 / hr** | `30–60 / hr` |
| **Multi-OS + formal matrix** | `4.1 min` (`9.9 min` p99) | **~230 / hr** (`~60/hr` at batch=4) | `~14 / hr` |

## Quick start

```sh
cargo install --git https://github.com/stefanpenner/git-mq   # --no-default-features skips the TUI
cd /path/to/your/repo
git mq init                                                  # writes .mq.toml (auto_drain = true)
git mq hook install                                          # blocks direct pushes to main
```

From any worktree or branch:

```sh
git mq submit --wait          # enqueue + block until landed (exit 0) or quarantined (exit 1)
git mq submit                 # non-blocking enqueue (~50 ms); follow with `git mq watch <id>` for stacks
git mq drain --once --push    # verify next batch, bisect failures, push passing main
git mq impact <refA> [refB]   # show affected/verify targets and whether two refs are independent
git mq stats                  # print throughput, latency buckets, and impact metrics
git mq ui                     # live dashboard
```

After `drain` pushes `origin/main`, `git mq sync` rebases linked worktrees onto the new tip and `[hooks] post_land` notifies listeners.

## Agent setup (`AGENTS.md` or MCP)

All commands output compact JSON when stdout is not a TTY. Set `MQ_OWNER` and `MQ_SESSION` so failure cards link back to the agent session:

```text
1. Before editing, check `git mq status`, `git mq wt dag`, and `git mq failures` to see active work, avoid file collisions, or stack with `--from` / `--after`.
2. Keep the primary root checkout for coordination only (`status`, `wt`, `claim`). Create a leased worktree (`git mq wt new <slug> [--from <parent>] [--after <dep>] --owner <agent>`) for all edits, builds, tests, and commits.
3. Submit with `git mq submit --wait` (add `--drain` if `auto_drain = false`). For stacked submits, run `git mq submit` then `git mq watch <id>`.
4. On exit `0`, your commit landed. On exit `1`, read the `<= 2 KB` failure card. If it is your failure, fix it in the warm worktree and run `git mq submit --replaces <id> --wait`, or withdraw it with `git mq cancel <id>`.
5. If stacked `--after` someone else's failure, keep waiting: your item stays queued and verifies once they replace it, or fails with `parent ... abandoned` if their `owner_ttl_secs` window expires.
6. Run `git mq sync` to stay rebased on `main`.
```

For MCP clients (Codex, Claude Code, VS Code), run `git mq mcp` (exposes `mq_submit`, `mq_status`, `mq_impact`, `mq_stats`, `mq_claim`, and `mq_wt_*`).

## When a batch fails

1. `git-mq` splits the batch, lands passing commits onto `main`, and isolates the commit that broke. When `[impact]` and `failed_targets` (or `summary_format = "bazel_bep"`) identify a single independent suspect, `git-mq` quarantines that suspect right away and runs one verify pass over the remaining items before landing them.
2. Failed items move to `refs/mq/failed/<id>` with a `<= 2 KB` JSON error card:

```json
{
  "item_id": "api-fix-3d94fe35",
  "reason": "gate_failed",
  "gate": "verify",
  "summary": "gate 'verify' failed with exit code 3",
  "tail": "//site:smoke_test FAILED in 1.6s\nFAIL: bundle exceeds 6 MiB cap",
  "retry_command": "git checkout -B api-fix 3d94fe35 && git rebase c20428a8 && git mq submit",
  "session": "conversation://7d972308-..."
}
```

3. The submitter owns the failure during `owner_ttl_secs` (default `1800`s; see [Stacks & ownership](#stacks--ownership)). `git mq submit --wait` returns exit `1` with the card to the submitter. An optional `[hooks] on_fail` command (`git mq fix <id>`) may run on their behalf, while `git mq claim --next` only picks up abandoned or expired items.

## Stacks & ownership

Every quarantined item has one owner until fixed, cancelled, or reaped. Model-checked in [`formal/tla/StackOwnership.tla`](formal/tla/StackOwnership.tla).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/stacks-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/stacks-light.svg">
  <img alt="git-mq submitter-accountable stacks: a failed item is quarantined and owned by its submitter, who fixes it with submit --replaces or cancels it; if the owner window lapses a waiter reaps it and its stacked descendants are cancelled. Children stacked --after a quarantined parent stay queued and land automatically once it is fixed." src="docs/stacks-light.svg" width="1060">
</picture>

- **Fix or cancel:** run `git mq submit --replaces <id>` to requeue a fix, or `git mq cancel <id>` to withdraw it. Editing inside the worktree or running `git mq claim <id>` renews the owner TTL (`[queue] owner_ttl_secs`). Ownership can be extended or transferred explicitly by ID, never revived after expiration.
- **Blocked children hold in queue:** items submitted `--after` a quarantined parent wait under `blocked` in `git mq status`. When the parent submits `--replaces`, children retarget and verify automatically. During bisect, unrelated siblings continue landing while blocked dependents hold.
- **Expired owners:** if the owner TTL expires while another item is waiting `--after` it, the waiter marks the parent `abandoned` and cancels unlanded descendants so blocked submitters unblock. Failures with no waiters stay quarantined.
- **No daemon needed:** `submit --wait` and `watch` drive draining and expiry checks automatically while work is queued.

## Stacked worktrees (optional)

`git mq worktree` (`git mq wt`) is optional; if you manage Git worktrees yourself, you can ignore it.

```sh
git mq wt new api --from auth                 # branch off auth and add `--after auth`
git mq wt dag                                # show worktree slots, dependencies, and queue state
git mq wt rm auth --archive                  # snapshot dirty work to refs/mq/archived/<name>, then remove/park
```

- **Parent rewrites:** `git mq sync` uses `git rebase --onto` from stored cut-points (`refs/mq/base/*`) even if `auth` amends or resets. Repeated `--from` flags create an octopus merge-base (`--from auth --from db`).
- **Automatic cleanup:** clean worktrees are removed (or reset into a warm slot) after landing and run `[hooks] on_prune`. Expired empty leases are deleted; expired dirty worktrees become claimable error cards in `git mq claim --next`.
- Use `git mq wt renew` to extend long tasks and `git mq wt adopt --scan` to clean up unmanaged worktrees.

### Warm worktree pool (`pool_size`)

Build tools that key caches by workspace path (Bazel, Cargo `target/`, Buck2, CMake, Node) cold-start in fresh directories. Setting `pool_size` under `[worktrees]` reuses `<dir>/wt-slot-1` .. `wt-slot-N` across tasks:

- **Task symlinks:** `git mq wt new feat-auth` creates a symlink `<dir>/feat-auth -> wt-slot-1` (Unix) and shows `slot=wt-slot-1` in `wt new`, `wt dag`, and `git mq ui`. Agents work under `<dir>/feat-auth` while build tools keep using the stable `wt-slot-1` path.
- **Cache reuse on release:** when a slotted worktree lands, is removed cleanly with `wt rm`, or expires empty, `git-mq` deletes the symlink, cleans tracked/untracked files (`git clean -fd`), and skips `[hooks] on_prune`. Ignored build directories (`target/`, `node_modules/`, `build/`) stay intact unless `clean_ignored = true` is set (`git clean -fdx`).
- **Overflow:** unlanded or dirty (`Claimable`) slots are never reused until resolved. When every slot is busy, `wt new` falls back to `<dir>/<slug>`.

## Config (`.mq.toml`)

`git-mq` loads `.mq.toml` from the target branch commit so candidate branches cannot weaken gates.

```toml
[queue]
target_branch = "auto"
batch_size = 4
adaptive_batch = true
auto_drain = true       # git mq init default; set false when running a separate `git mq drain` daemon
coalesce_secs = 10      # wait briefly when idle so concurrent submits batch together
owner_ttl_secs = 1800   # seconds a submitter owns a quarantined item before blocked waiters may reap it
direct_push = "block"   # enforced by `git mq hook install` ("block", "block_during_drain", "allow")

[worktrees]
dir = ".worktrees"
pool_size = 4           # reuse wt-slot-1..4 with <dir>/<slug> task symlinks (0 = off)
slot_prefix = "wt-slot-"
clean_ignored = false   # keep ignored build directories warm across slot reuse
default_ttl_secs = 1800
protect = []            # worktree names/paths excluded from `wt adopt --scan`

[[gates]]
name = "test"
run = "cargo test"
paths = ["src/**", "tests/**", "Cargo.toml"]
retry_exit_codes = [34, 36, 75]   # retry transient infrastructure exit codes instead of bisecting
retry_patterns = ["Operation timed out", "UNAVAILABLE"]   # retry matching transient log lines
max_retries = 2
```

### Build-graph scoping (`[impact]`)

To test only affected targets on each commit and enable target-level bisect:

```toml
[impact]
driver = "bazel"                           # built-in Bazel driver, OR `cmd = "..."` (stdin/stdout JSON v1)
universe = ["//...", "//rbe:verify_matrix"]

[[gates]]
name = "verify"
run = 'bazel test --config=rbe-verify --build_event_json_file="$MQ_SUMMARY_JSON" --target_pattern_file="$MQ_VERIFY_TARGETS_FILE"'
scope = "impact"                           # writes target list to MQ_VERIFY_TARGETS_FILE and sets MQ_VERIFY_MODE
summary_format = "bazel_bep"               # reads failed_targets/passed_targets from Bazel BEP JSON
```

The built-in `bazel` driver reads Bazel tags (`mq-barrier`, `mq-always-verify`, `mq-ignore-affected`), expands explicit `universe` suites via `tests(...)`, and falls back to `MQ_VERIFY_MODE=full` whenever a commit edits `BUILD`/`BUILD.bazel`/`*.bzl`/`MODULE.bazel`/`.bazelrc`, touches a `MODULE.bazel`-referenced input, hits an `mq-barrier` target, or fails/times out. With `[impact]` enabled, the scheduler automatically puts narrow commits in a fast lane (`fast_lane_max_targets`, default `16`), packs commits with overlapping `verify` targets together, isolates `barrier` commits, and bounds deferral via `max_defer_secs` (default `300`, or set `schedule = "fifo"` to keep strict FIFO ordering). Custom build systems can configure `cmd` instead (reads `{schema_version, base_sha, changes}` on stdin and writes `{schema_version, results}` on stdout).

Gates run as plain shell commands, so pointing one at Bazel RBE, Buck2, or a remote test cluster tests whole batches in parallel with a warm local analysis cache.

### Sandboxed execution (`[executor]`)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/firecracker-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/firecracker-light.svg">
  <img alt="Single Linux KVM merge-queue host architecture: agents submit PRs into host /repo/.git refs/mq/queue/*; git-mq drain holds SSH and cache keys on the host, restores fresh ~0.58 s copy-on-write Firecracker MicroVMs over host-local vsock with no eth0, no creds, RO cache, and SIGKILL, optionally dispatches compile and test work to a remote build cluster through a read-only vsock cache proxy (0 B PR cache writes), bisects failures into <= 2 KB cards, pushes passing commits to origin/main, and warms snapshots and remote cache post-merge" src="docs/firecracker-light.svg" width="1060">
</picture>

By default gates run directly in the local worktree (`[executor] kind = "local"`). Setting `kind = "firecracker_vsock"` keeps `/repo/.git`, `refs/mq/*`, SSH/cache keys, base snapshots, and `git push` on one Linux KVM merge-queue host while running every batch and bisect split in a fresh copy-on-write Firecracker microVM (`no eth0`, `no creds`, `SIGKILL`).

Guest builds receive candidate changes and `MQ_VERIFY_TARGETS_FILE` over host-local `AF_VSOCK` without exposing `.git` history or host secrets, can offload compile and test actions to an optional remote build cluster, and read shared remote caches through a host-side `vsock` proxy where `speculative_ac_policy = "block"` rejects unlanded `ActionCache.UpdateActionResult` writes (`0 B` PR cache writes); only trusted post-merge runs warm caches and snapshots. Build the guest init daemon with `cargo build --release --bin mq-guest-agent` on Linux and run [`scripts/test-firecracker-kvm.sh`](scripts/test-firecracker-kvm.sh) on a `/dev/kvm` host to verify live snapshot restore, isolation, and RBE proxy enforcement.

- **Pre-push guard:** `git mq hook install` blocks direct pushes to `main` across worktrees while allowing `drain`, feature branches, and `refs/mq/*`. Set `GIT_MQ_ALLOW_DIRECT_PUSH=1` when idle (`GIT_MQ_FORCE_DIRECT_PUSH=1` during an active drain) to override.
- **Remote sync (experimental):** `queue_sync = "local"` (default) keeps `refs/mq/*` local. Setting `queue_sync = "remote"` syncs queue, failure, and claim refs over `origin` so multiple hosts can share one runner (~300–800 ms submit latency; cards remain local). See [PR #1](https://github.com/stefanpenner/git-mq/pull/1).
- **Storage layout:** queue refs (`refs/mq/{queue,failed,claimed}/*`), worktree cut-points (`refs/mq/base/*`), and archives (`refs/mq/archived/*`) live in Git refs; local state and logs live under `.git/mq/`.

## Formal verification

- **Lean 4** (`formal/lean/MergeQueue.lean`, zero `sorry`): bisect, conservation, and truncation proofs.
- **TLA+** (`formal/tla/`): model-checked specs for `StackOwnership`, `MergeQueue`, `ClaimLease`, `StateLock`, `PrePushGuard`, `WorktreeLease`, `FixerDispatch`, and `CancelReplacePrune`.

Run `./formal/verify.sh` to check both.

## License

MIT. See [LICENSE](LICENSE).
