# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Local PRs, stacked worktrees, and a merge queue in Git refs, for coding agents.

GitHub PRs, stacked diffs, and cloud merge queues work well for humans. They break down when local agents push branches all day: cold runners take minutes per PR, CI credits disappear, and agents burn context polling logs.

`git-mq` runs that loop locally on one warm worktree. Only verified `main` hits `origin`:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/flow-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/flow-light.svg">
  <img alt="git-mq local workflow: parallel or stacked agent worktrees submit into a local Git refs queue, verified in speculative batches on one warm worktree; passing batches push verified origin/main and clean worktrees, failures auto-bisect into small error cards claimed by agents" src="docs/flow-light.svg" width="1060">
</picture>

**Built for 20+ parallel agents** ([Rust benchmark](examples/bench.rs)): `git-mq` adds **~37–106 ms/commit** of local queue overhead (`batch_size` 4–64), so throughput is bounded only by your gate:

| Gate profile | Typical gate time | `git-mq` (`16`-branch batch) | Serialized 1-by-1 |
|---|---:|---:|---:|
| **Warm RBE cache hit** | `2–3 s` | **~20,000+ / hr** | `1,200–1,800 / hr` |
| **Incremental test** | `15 s` | **~3,650 / hr** | `240 / hr` |
| **1–2 min build** | `60–120 s` | **~475–950 / hr** | `30–60 / hr` |
| **Multi-OS + formal matrix** | `4.1 min` (`9.9 min` p99) | **~230 / hr** (`~60/hr` at batch=4) | `~14 / hr` |

## Try it in 10 seconds

```sh
cargo install --git https://github.com/stefanpenner/git-mq   # --no-default-features skips the TUI
cd /path/to/your/repo
git mq init                                                  # writes .mq.toml (auto_drain = true)
git mq hook install                                          # blocks direct pushes to main
```

From any worktree or branch:

```sh
git mq submit --wait          # enqueue + wait passively (exit 0 = landed, exit 1 = <=2 KB failure card)
git mq submit                 # non-blocking enqueue (~50 ms); follow with `git mq watch <id>` for stacks
git mq drain --once --push    # manual drain: tests the batch, bisects failures, pushes green main
git mq impact <refA> [refB]   # check affected/verify targets and whether two refs are independent
git mq ui                     # live dashboard
```

After `drain` pushes `origin/main`, every linked worktree sees the new tip immediately (`git mq sync` rebases onto it; `[hooks] post_land` notifies long-running workers).

## Wire your agents (`AGENTS.md` or MCP)

Every command outputs compact JSON when stdout is not a TTY. Add this to `AGENTS.md` (and set `MQ_OWNER` / `MQ_SESSION` if you want failure cards to link back to the agent session):

```text
1. When planning work, inspect in-flight queue and worktrees (`git mq status`, `git mq wt dag`, `git mq failures`, and touched files in active/queued/quarantined worktrees) to see how your plan or in-flight work should adapt (avoid collisions, sequence/stack with `--from` / `--after`, claim overlapping work, or land conflict-free prerequisites first).
2. Keep the primary root checkout strictly coordination-only (`git mq status`, `git mq wt`, `git mq claim`) — create or work in a clean leased worktree (`git mq wt new <slug> [--from <parent>] [--after <dep>] --owner <agent>`), and run all file edits, builds, tests, and commits there so root never contends on build locks or dirty trees.
3. Run `git mq submit --wait` (directly or via a watcher subagent/agent; add `--drain` if `auto_drain = false`). For stacked submits, use `git mq submit` then `git mq watch <id>`.
4. On exit `0`, your commit landed. On exit `1`, read the returned `<= 2 KB` card. If it is your failure, you OWN it for `owner_ttl_secs` (default 30 min; working in its worktree or `git mq claim <id>` extends it): fix it while warm and run `git mq submit --replaces <id> --wait`, or `git mq cancel <id>` (cascades to anything stacked on it). If it says `parent ... cancelled/abandoned`, your stack lost its base: restack and submit fresh, or drop it.
5. Stacked on someone else's failure? Keep waiting: your item stays queued (blocked) and lands automatically once they fix it. If their owner window lapses, your waiter reaps it and you get `parent ... abandoned`.
6. Run `git mq sync` to stay rebased on `main`.
```

For MCP clients (Codex, Claude Code, VS Code), run `git mq mcp` (includes `mq_submit`, `mq_status`, `mq_impact`, `mq_claim`, and `mq_wt_*`).

## When a batch fails

1. `git-mq` bisects the batch, lands every passing branch onto `main`, and isolates the single commit that broke. With `[impact]` and `failed_targets` (or `summary_format = "bazel_bep"`), it partitions `(innocent, suspects)` and fast-quarantines independent sole culprits while still verifying every innocent commit before landing.
2. The failing commit moves to `refs/mq/failed/<id>` with a `<= 2 KB` JSON card so the fixer never reads megabytes of CI logs:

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

3. The submitter owns the failure (see [Stacks & ownership](#stacks--ownership)): `git mq submit --wait` exits `1` with the card straight to the warm submitter. A configured `[hooks] on_fail` fixer (`git mq fix <id>`) may act as the submitter's delegate while the owner window is open; `git mq claim --next` never takes a failure from a live owner.

## Stacks & ownership

Every outcome has an owner. A failed item is **quarantined and owned by its submitter**, not handed to whoever claims it next. Model-checked in [`formal/tla/StackOwnership.tla`](formal/tla/StackOwnership.tla).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/stacks-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/stacks-light.svg">
  <img alt="git-mq submitter-accountable stacks: a failed item is quarantined and owned by its submitter, who fixes it with submit --replaces or cancels it; if the owner window lapses a waiter reaps it and its stacked descendants are cancelled. Children stacked --after a quarantined parent stay queued and land automatically once it is fixed." src="docs/stacks-light.svg" width="1060">
</picture>

- **Fix or cancel:** the owner runs `git mq submit --replaces <id>` to requeue a fix, or `git mq cancel <id>` to withdraw it. Working in the item's worktree or `git mq claim <id>` extends the owner window (`[queue] owner_ttl_secs`, default 1800). Ownership can be extended or handed off by explicit id, never revived after it lapses.
- **Stacks wait, they don't churn:** items submitted `--after` a quarantined parent stay queued (`git mq status` lists them under `blocked`). No dep-failed, no retry, no restack: `--replaces` rewires them onto the fix and they verify automatically, in the same batch if possible. Bisect defers them while unrelated items keep landing.
- **No orphans:** if the owner window lapses while someone is blocked on it, that waiter reaps it: the parent becomes `abandoned` and every unlanded descendant is cancelled, so each affected submitter gets an answer. A failure nobody waits on is left alone.
- **Waiters drive progress:** `submit --wait` / `watch` keep a drain running when something is ready and reap expired owners, so no background daemon is required.

## Stacked worktrees (optional)

If you manage worktrees yourself, skip this. `git mq worktree` (short alias: `git mq wt`) does nothing unless you use it.

```sh
git mq wt new api --from auth                 # branch off auth; guaranteed to land after auth
git mq wt dag                                # see live worktrees, slots, dependencies, and queue state
git mq wt rm auth --archive                  # snapshot dirty work to a Git ref, then park/remove
```

- **Parent rewrites don't break children:** `git mq sync` rebases stacked worktrees cleanly via `--onto` even if `auth` amends or runs `git reset`. Multiple `--from` flags work too (e.g. `--from auth --from db`).
- **Worktrees don't pile up on disk:** clean worktrees are removed automatically when their commit lands (running `[hooks] on_prune` to drop Bazel/Cargo caches). Expired empty leases are deleted automatically; expired dirty ones show up as salvage cards in `git mq claim --next` (salvage is a fresh submission, never a revival of a reaped item).
- Use `git mq worktree renew` for long tasks and `git mq worktree adopt --scan` to clean up pre-existing worktrees.

### Warm pooled worktrees (`pool_size`)

Build systems that key caches or daemons by workspace path (Bazel Skyframe output bases, Cargo `target/`, Buck2, CMake, Node) normally cold-start in every fresh worktree. Set `pool_size` under `[worktrees]` to recycle a fixed pool of warm worktree directories (`<dir>/wt-slot-1` .. `wt-slot-N`) across tasks:

- **Task-named symlink aliases:** `git mq wt new feat-auth` creates a symlink `<dir>/feat-auth -> wt-slot-1` (on Unix) and displays `slot=wt-slot-1` alongside the alias path in `wt new`, `wt dag`, and `git mq ui`. Humans and agents navigate `<dir>/feat-auth`, while build tools resolve the stable `wt-slot-1` path and keep their analysis cache and daemon warm.
- **Cache-preserving parking:** When a slotted worktree lands, is removed via `wt rm` (after `--archive` if dirty), or expires empty, `git-mq` deletes the alias symlink, detaches the slot cleanly via `git clean -fd`, and skips `[hooks] on_prune`. Gitignored build caches inside the worktree (`target/`, `node_modules/`, `build/`) stay warm by default; set `clean_ignored = true` if you want `git clean -fdx` instead.
- **Dirty-slot safety & overflow:** Unlanded/dirty (`Claimable`) slots are never overwritten or recycled until claimed, archived, or discarded. If all slots are occupied, `git mq wt new` overflows seamlessly to an ephemeral `<dir>/<slug>` directory.

## Config (`.mq.toml`)

`git-mq` reads `.mq.toml` from the target branch commit, so a candidate branch cannot weaken checks to get itself merged.

```toml
[queue]
target_branch = "auto"
batch_size = 4
adaptive_batch = true
auto_drain = true       # git mq init default; set false when running a separate `git mq drain` daemon
coalesce_secs = 10      # optional: wait briefly when idle so burst submits batch together
owner_ttl_secs = 1800   # how long a submitter owns its quarantined item before blocked waiters may reap it
direct_push = "block"   # enforced by `git mq hook install` ("block", "block_during_drain", "allow")

[worktrees]
dir = ".worktrees"
pool_size = 4           # optional: recycle wt-slot-1..4 with <dir>/<slug> task symlinks (0 = off)
slot_prefix = "wt-slot-"
clean_ignored = false   # keep gitignored build caches (target/, node_modules/) warm across reuses
default_ttl_secs = 1800
protect = []            # worktree names/paths never auto-reaped by `wt adopt --scan`

[[gates]]
name = "test"
run = "cargo test"
paths = ["src/**", "tests/**", "Cargo.toml"]
retry_exit_codes = [34, 36, 75]   # retry transient build-farm blips instead of bisecting
retry_patterns = ["Operation timed out", "UNAVAILABLE"]   # also retry matching transient log lines
max_retries = 2
```

### Graph-aware scoping (`[impact]`)

For monorepos or multi-target builds (such as Bazel), add an `[impact]` analyzer so `git-mq` verifies only affected targets and uses `failed_targets` for scope-guided blame:

```toml
[impact]
driver = "bazel"                           # built-in Bazel driver, OR `cmd = "..."` (stdin/stdout JSON v1)
universe = ["//...", "//rbe:verify_matrix"]

[[gates]]
name = "verify"
run = 'bazel test --config=rbe-verify --build_event_json_file="$MQ_SUMMARY_JSON" --target_pattern_file="$MQ_VERIFY_TARGETS_FILE"'
scope = "impact"                           # sets MQ_VERIFY_MODE=scoped|full and MQ_VERIFY_TARGETS_FILE
summary_format = "bazel_bep"               # harvests failed_targets/passed_targets natively from Bazel BEP
```

The built-in `bazel` driver reads Bazel tags directly (`mq-barrier`, `mq-always-verify`, `mq-ignore-affected`), resolves `.bzl` loads via `rbuildfiles(...)`, scans `MODULE.bazel` inputs, and fails closed to `barrier` (`MQ_VERIFY_MODE=full`) on any graph edit, error, or timeout. Custom build systems can set `cmd` instead (reads `{schema_version, base_sha, changes}` on stdin, returns `{schema_version, results}` on stdout).

Gates are plain shell commands, so pointing one at Bazel RBE, Buck2, or a remote test cluster verifies whole batches in parallel while keeping the local runner's analysis cache warm.

- **Pre-push break-glass:** `git mq hook install` blocks direct pushes to `main` across all worktrees while letting `drain`, feature branches, and `refs/mq/*` through. Set `GIT_MQ_ALLOW_DIRECT_PUSH=1` for an idle override (`GIT_MQ_FORCE_DIRECT_PUSH=1` during an active drain).
- **Remote mode (experimental):** By default (`queue_sync = "local"`), `refs/mq/*` stays local and offline. Setting `queue_sync = "remote"` syncs queue/failure/claim refs over `origin` so multiple machines can feed one runner (~300–800 ms submit latency; cards remain local). See [PR #1](https://github.com/stefanpenner/git-mq/pull/1) for the multi-machine RFC.
- **How state is stored:** Queue refs (`refs/mq/{queue,failed,claimed}/*`), worktree cut-points (`refs/mq/base/*`), and lossless archives (`refs/mq/archived/*`) live in standard Git refs; local metadata lives in `.git/mq/`.

## Formal verification

- **Lean 4** (`formal/lean/MergeQueue.lean`, zero `sorry`): bisect, conservation, and truncation proofs.
- **TLA+** (`formal/tla/`): model-checked specs for `StackOwnership` (every terminal state has an owner; stacks hold; waiters reap), `MergeQueue`, `ClaimLease`, `StateLock`, `PrePushGuard`, `WorktreeLease`, `FixerDispatch`, and `CancelReplacePrune`.

Run `./formal/verify.sh` to check both.

## License

MIT. See [LICENSE](LICENSE).
