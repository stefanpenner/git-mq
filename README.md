# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

One Git-native merge queue: laptop multi-agent to Firecracker + GitHub PRs.

Same scheduler, same bisect, same Git refs, same Lean 4 + TLA+ core at every scale:
- **On your laptop:** Run parallel coding agents in reused worktrees, submit commits with `git mq submit --wait` (or MCP), and return small (`<= 2 KB`) failure cards when a check fails.
- **With a build cluster:** Test only the targets each change affects, let small changes pass ahead of full rebuilds, and share one remote build cache.
- **In production on GitHub:** Verify untrusted pull requests inside disposable Firecracker microVMs, and land them through GitHub's native **Approve** and **Enable auto-merge** buttons via polling or webhooks.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/flow-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/flow-light.svg">
  <img alt="git-mq workflow: side-by-side command comparison from standard Git (checkout -b, commit, push PR, pull --rebase) to git-mq (wt new + cd, unchanged commit, submit --wait, sync) above a single-host pipeline with agent worktrees, git-mq drain, warm worktree, optional remote build cluster and cache, origin/main atomic push, and <= 2 KB failure cards" src="docs/flow-light.svg" width="1060">
</picture>

| Scale | Submitters | Gate Execution | Added Pieces |
|---|---|---|---|
| **On your laptop** | Parallel agents / devs (`CLI` / `MCP`) | Local warm worktree (`kind = "local"`) | `git mq init` |
| **With a build cluster** | Local + LAN agents | Affected targets only + shared remote cache | `[impact] driver = "bazel"` (or `cmd`) |
| **In production on GitHub** | Local agents **+** GitHub PRs (including forks) | Disposable Firecracker microVMs + read-only cache proxy | `mq-fc-executor` + `mq-gh-bridge` (poll or webhooks) |

Queue overhead is **~37–106 ms per commit** across `4–64` branch batches ([benchmark](examples/bench.rs)), so gate speed sets throughput:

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
git mq submit --wait          # enqueue and block until landed (exit 0) or quarantined (exit 1)
git mq submit                 # non-blocking enqueue (~50 ms); follow with `git mq watch <id>` for stacks
git mq drain --once --push    # verify next batch, bisect failures, push passing main
git mq impact <refA> [refB]   # show affected/verify targets and whether two refs conflict
git mq stats                  # print throughput, latency buckets, and impact metrics
git mq ui                     # live dashboard
```

After `drain` updates `origin/main`, `git mq sync` rebases linked worktrees onto the new tip and triggers `[hooks] post_land`.

## Agent setup (`AGENTS.md` or MCP)

All commands print compact JSON when stdout is not a TTY. Set `MQ_OWNER` and `MQ_SESSION` so failure cards link back to the active session:

```text
1. Before editing, check `git mq status`, `git mq wt dag`, and `git mq failures` to see active work, avoid file collisions, or stack with `--from` / `--after`.
2. Keep the primary root checkout for coordination only (`status`, `wt`, `claim`). Create a leased worktree (`git mq wt new <slug> [--from <parent>] [--after <dep>] --owner <agent>`) for all edits, builds, tests, and commits.
3. Submit with `git mq submit --wait` (add `--drain` if `auto_drain = false`). For stacked submits, run `git mq submit` then `git mq watch <id>`.
4. On exit `0`, your commit landed. On exit `1`, read the `<= 2 KB` failure card. If it is your failure, fix it in the warm worktree and run `git mq submit --replaces <id> --wait`, or withdraw it with `git mq cancel <id>`.
5. If stacked `--after` someone else's failure, keep waiting: your item stays queued and verifies once they replace it, or fails with `parent ... abandoned` if their `owner_ttl_secs` window expires.
6. Run `git mq sync` to stay rebased on `main`.
```

For MCP clients (Codex, Claude Code, VS Code), `git mq mcp` exposes `mq_submit`, `mq_status`, `mq_impact`, `mq_stats`, `mq_claim`, and `mq_wt_*`.

## When a batch fails

1. `git-mq` bisects the batch, lands passing commits onto `main`, and isolates the failing commit. When `[impact]` and `failed_targets` (or `summary_format = "bazel_bep"`) point to one independent suspect, `git-mq` quarantines it right away and runs one verify pass over the remaining items.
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

3. The submitter owns the failure during `owner_ttl_secs` (`1800`s by default; see [Stacks & ownership](#stacks--ownership)). `git mq submit --wait` exits `1` with the card, `[hooks] on_fail` can invoke a fixer (`git mq fix <id>`), and `git mq claim --next` picks up only abandoned or expired items.

## Stacks & ownership

Each quarantined item keeps a single owner until fixed, cancelled, or reaped. Model-checked in [`formal/tla/StackOwnership.tla`](formal/tla/StackOwnership.tla).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/stacks-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/stacks-light.svg">
  <img alt="git-mq submitter-accountable stacks: a failed item is quarantined and owned by its submitter, who fixes it with submit --replaces or cancels it; if the owner window lapses a waiter reaps it and its stacked descendants are cancelled. Children stacked --after a quarantined parent stay queued and land automatically once it is fixed." src="docs/stacks-light.svg" width="1060">
</picture>

- Run `git mq submit --replaces <id>` to requeue a fix, or `git mq cancel <id>` to drop it. Editing the worktree or running `git mq claim <id>` renews the TTL (`owner_ttl_secs`), which can be transferred explicitly but never revived once expired.
- Items submitted `--after` a quarantined parent wait under `blocked` in `git mq status`, retarget automatically when `--replaces` arrives, and let unrelated siblings keep landing during bisects.
- If `owner_ttl_secs` expires while a stacked child is waiting, the waiter marks the parent `abandoned` and cancels unlanded descendants so blocked submitters unblock. Failures with no waiters stay quarantined.
- `submit --wait` and `watch` drive draining and expiry checks automatically without a background daemon.

## Stacked worktrees (optional)

`git mq worktree` (`git mq wt`) is optional; if you manage Git worktrees yourself, you can ignore it.

```sh
git mq wt new api --from auth                 # branch off auth and add `--after auth`
git mq wt dag                                # show worktree slots, dependencies, and queue state
git mq wt rm auth --archive                  # snapshot dirty work to refs/mq/archived/<name>, then remove/park
```

- `git mq sync` uses `git rebase --onto` from stored cut-points (`refs/mq/base/*`) even after amending or resetting a parent branch. Repeating `--from` creates an octopus merge-base (`--from auth --from db`).
- Clean worktrees are deleted (or returned to a pool slot) after landing and run `[hooks] on_prune`. Expired empty leases are removed; expired dirty worktrees become claimable error cards in `git mq claim --next`.
- Use `git mq wt renew` for long tasks and `git mq wt adopt --scan` to clean up stale worktrees.

### Warm worktree pool (`pool_size`)

Build tools that key caches by workspace path (Bazel, Cargo `target/`, Buck2, CMake, Node) cold-start in fresh directories. Setting `pool_size` under `[worktrees]` reuses `<dir>/wt-slot-1` .. `wt-slot-N` across tasks:

- `git mq wt new feat-auth` creates a symlink `<dir>/feat-auth -> wt-slot-1` (Unix) and shows `slot=wt-slot-1` in `wt new`, `wt dag`, and `git mq ui`.
- When a slotted worktree lands, is removed cleanly, or expires empty, `git-mq` deletes the symlink, cleans untracked files (`git clean -fd`), and skips `[hooks] on_prune`. Ignored build caches (`target/`, `node_modules/`, `build/`) stay warm unless `clean_ignored = true`.
- Unlanded or dirty (`Claimable`) slots stay pinned until resolved; when every slot is busy, `wt new` falls back to `<dir>/<slug>`.

## Config (`.mq.toml`)

`git-mq` reads `.mq.toml` from the target branch ref so candidate branches cannot weaken gates.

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

To test only affected targets per commit and bisect on failed target labels:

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

- The built-in `bazel` driver reads Bazel tags (`mq-barrier`, `mq-always-verify`, `mq-ignore-affected`) and falls back to `MQ_VERIFY_MODE=full` on build/config edits (`BUILD`, `BUILD.bazel`, `*.bzl`, `MODULE.bazel`, `.bazelrc`), barrier hits, or analyzer errors.
- Narrow commits (`<= fast_lane_max_targets`, default `16`) jump ahead in a fast lane, overlapping targets batch together, barriers run isolated, and `max_defer_secs` (default `300`) prevents starvation (set `schedule = "fifo"` for strict FIFO).
- Custom build tools can configure `cmd` instead (reads `{schema_version, base_sha, changes}` on stdin, writes `{schema_version, results}` on stdout).

### Sandboxed execution (`[executor]`)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/firecracker-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/firecracker-light.svg">
  <img alt="Single Linux KVM merge-queue host architecture: agents submit PRs into host /repo/.git refs/mq/queue/*; git-mq drain holds SSH and cache keys on the host, restores fresh ~0.58 s copy-on-write Firecracker MicroVMs over host-local vsock with no eth0, no creds, RO cache, and SIGKILL, optionally dispatches compile and test work to a remote build cluster through a read-only vsock cache proxy (0 B PR cache writes), bisects failures into <= 2 KB cards, pushes passing commits to origin/main, and warms snapshots and remote cache post-merge" src="docs/firecracker-light.svg" width="1060">
</picture>

By default gates run in the local worktree (`[executor] kind = "local"`). Setting `kind = "cmd"` delegates verification to any external sandbox over stdin/stdout JSON v1 (`ExecutorRequestV1` -> `ExecutorResponseV1`):

```toml
[executor]
kind = "cmd"
cmd = "mq-fc-executor --config firecracker.toml"
```

See [`docs/executor-protocol.md`](docs/executor-protocol.md) for the complete JSON v1 wire schema, timeout nesting, and attestation guarantees, and [`examples/firecracker-kvm/`](examples/firecracker-kvm/) for the Firecracker microVM runner (`mq-fc-executor`), Linux guest `/sbin/init` daemon (`mq-guest-agent`), sample config, and live [`test-firecracker-kvm.sh`](examples/firecracker-kvm/scripts/test-firecracker-kvm.sh) harness.

### GitHub PR integration (`mq-gh-bridge`)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/github-bridge-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/github-bridge-light.svg">
  <img alt="git-mq GitHub PR integration diagram showing the 3-piece Ruleset contract, Poll and HMAC-SHA256 Webhook triggers into mq-gh-bridge and git-mq drain, --no-ff CAS push to origin/main, native Merged PR closure, and <= 2 KB failure card posting" src="docs/github-bridge-light.svg" width="1060">
</picture>

- **Three-piece Ruleset on `main`:** enable **Allow auto-merge**, require reviews + the `git-mq` check, and restrict pushes to `git-mq[bot]` only.
- **Never green while open:** `mq-gh-bridge` holds the `git-mq` check at `queued` / `in_progress` on open PRs so stale approvals cannot bypass the queue or race GitHub auto-merge.
- **Poll or Webhook -> one core:** run `mq-gh-bridge poll` behind NAT (`5s` GraphQL) or `mq-gh-bridge webhook` (`POST /webhook` with `X-Hub-Signature-256` HMAC verification + fallback poll) over one `reconcile_once()` engine.
- **Native merge & cards:** `strategy = "merge"` (`--no-ff`) flips same-repo and fork PRs to **Merged** natively when `origin/main` advances, retargets stacked children (`--after`), and quarantines failures into sticky `<= 2 KB` PR comments + `disablePullRequestAutoMerge`.

See [`examples/github-bridge/`](examples/github-bridge/) for the daemon (`mq-gh-bridge`), sample config, and integration tests.

- `git mq hook install` blocks direct pushes to `main` across worktrees while allowing `drain`, feature branches, and `refs/mq/*` (`GIT_MQ_ALLOW_DIRECT_PUSH=1` or `GIT_MQ_FORCE_DIRECT_PUSH=1` overrides).
- `queue_sync = "remote"` (experimental, default `"local"`) syncs queue/failure/claim refs through `origin` (~300–800 ms submit latency; cards stay local). See [PR #1](https://github.com/stefanpenner/git-mq/pull/1).
- Queue state lives in Git refs (`refs/mq/{queue,failed,claimed}/*`, `refs/mq/base/*`, `refs/mq/archived/*`); logs and metrics live under `.git/mq/`.

## Formal verification

- **Lean 4** (`formal/lean/MergeQueue.lean`, zero `sorry`): bisect, conservation, and truncation proofs.
- **TLA+** (`formal/tla/`): model-checked specs for `StackOwnership`, `MergeQueue`, `ClaimLease`, `StateLock`, `PrePushGuard`, `WorktreeLease`, `FixerDispatch`, `CancelReplacePrune`, and `ExecutorProtocol`.

Run `./formal/verify.sh` to check both.

## License

MIT. See [LICENSE](LICENSE).
