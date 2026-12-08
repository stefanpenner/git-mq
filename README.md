# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**A Git-based, local-first merge queue with stacked worktrees.**

Running parallel coding agents across Git worktrees solves file conflicts, not integration.
You either let agents race to rebase and push directly to `main` (and watch two green branches break each other), or you route every branch through PRs and GitHub Actions — where cold runners, cache restores, and cloud queue waits add minutes and CI cost to every landing.

`git-mq` runs the merge queue where your code already lives, scaling cleanly from a handful of agents to a large fleet:

- **Queue state stays local in Git (`refs/mq/*`).** No database, no hosted service, no PR ceremony, and no scratch-ref chatter on `origin` — only verified `main` is pushed.
- **One warm worktree runs the checks.** Incremental build caches stay hot between batches instead of starting cold on ephemeral VMs.
- **Easy to back with a build farm.** Gates are plain shell commands — point one at Bazel RBE, Buck2, or a remote test cluster so a whole batch of branches shares one parallel, multi-platform run.
- **Speculative batching with auto-bisect.** Passing branches land together in one atomic push; a bad commit gets isolated without blocking its siblings.
- **Stacked worktrees (`git mq wt`, optional).** Lease dependent worktrees (`--from`, `--after`) into a landing DAG that survives `amend`/`reset`, auto-reaps on land, and turns abandoned checkouts into `<= 2 KB` claimable cards.

| | GitHub Actions + Merge Queue | `git-mq` |
|---|---|---|
| **Landing overhead** | minutes | **ms** |
| **Verify a batch (4–16+ branches)** | minutes – tens of minutes | **seconds – minutes** |
| **Infrastructure cost** | GHA minutes + MQ tier | **$0** (Git refs) |
| **Agent landing overhead** | PR polling + MB logs | **0 tokens, `<= 2 KB` card** |

*Measured on a 400-target Linux + Windows Rust/Bazel repo:* cold CI takes 5–15 min per PR; `git-mq` on one warm worktree with Bazel RBE verifies a 4-branch batch in **2–90 s** (`< 2 s` on warm cache hits).

## When a batch fails

1. **Auto-bisect.** `git-mq` bisects the failing batch, lands every passing branch onto `main`, and isolates the single commit that broke.
2. **Quarantine with context.** The culprit moves to `refs/mq/failed/<id>` alongside a `<= 2 KB` JSON failure card containing the failing gate, repro command, bounded error tail, and the submitter's `--owner` / `--session` (`MQ_OWNER` / `MQ_SESSION`) metadata.
3. **Single-owner handoff.** Either `[hooks] on_fail` wakes or resumes the original agent session (`MQ_SESSION`), or any idle fixer claims the failure atomically via `git mq claim --next --owner <agent>` (a TLA+-verified Git compare-and-swap lease with TTL takeover if a fixer crashes) and receives both the error card and the original session ID.
4. **Fix or drop.** The fixer lands a replacement (`git mq submit --replaces <id>`) or drops the branch (`git mq discard <id>`), clearing the failure ref and claim automatically.

## Try it

### 1. Install and initialize

```sh
cargo install --git https://github.com/stefanpenner/git-mq   # --no-default-features skips the TUI
cd /path/to/your/repo
git mq init
git mq hook install                                          # enforce single-writer pushes to main across all worktrees
```

### 2. Wire your agents (`AGENTS.md` or MCP)

Every command outputs compact JSON automatically when stdout is not a TTY. Add these five lines to `AGENTS.md` (and set `MQ_OWNER` / `MQ_SESSION` in your harness if you want failure cards to carry submitter session provenance):

```text
1. Commit all changes in a clean worktree.
2. Run `git mq submit --name <slug>` to run a ~50 ms in-memory `git merge-tree` conflict preflight and enqueue your branch (`--no-preflight` skips preflight; `--drain` triggers a non-blocking background drain).
3. Run `git mq watch <id>` if you need to wait for land or quarantine.
4. Run `git mq status` to check `behind_target` and run `git mq sync` to rebase.
5. Run `git mq claim --next --owner <agent>` to claim a failure card (<=2 KB + original session), fix it, and run `git mq submit --replaces <id>` (or `git mq discard <id>`).
```

For MCP clients (Codex, Claude Code, VS Code), run `git mq mcp`. Commit `.mq.toml` and `AGENTS.md` to your target branch.

### 3. Drain and inspect

```sh
git mq drain --once --push    # test one batch, bisect if red, push atomically
git mq ui                     # live TUI: d drain, p pause, b bisect, l logs, f failure, r retry, x discard
```

## Config (`.mq.toml`)

`git-mq` always reads `.mq.toml` from the target branch commit, so a candidate branch cannot weaken your checks to get itself merged.

```toml
[queue]
target_branch = "auto"
batch_size = 4
adaptive_batch = true
auto_drain = false      # true: spawn a detached background drain on submit if DrainLock is free
direct_push = "block"   # "block" (default), "block_during_drain", or "allow"

[[gates]]
name = "lint"
run = "cargo clippy --all-targets -- -D warnings"

[[gates]]
name = "test"
run = "cargo test"
needs = ["lint"]
paths = ["src/**", "tests/**", "Cargo.toml"]
```

### Single-writer `pre-push` guard

`git mq hook install` writes a managed shim into `<git-common-dir>/hooks/pre-push` (inherited automatically by every linked worktree) and `git mq hook uninstall` removes it cleanly.
Under `direct_push = "block"` (default), direct pushes to the target branch are rejected with a pointer to `git mq submit`, while `git mq drain` pushes pass through automatically from the MQ worktree while holding `DrainLock`, and feature branches / `refs/mq/*` are never blocked.
Set `GIT_MQ_ALLOW_DIRECT_PUSH=1` for an idle break-glass push when no drain is active (`GIT_MQ_FORCE_DIRECT_PUSH=1` overrides during an active drain), or set `direct_push = "block_during_drain"` to allow idle direct pushes while blocking pushes during active drains.

## Scaling with a build farm (Bazel RBE, Buck2, remote test farms)

`git-mq` pairs directly with remote execution:

- The warm runner worktree keeps your local analysis graph hot while remote workers run builds and tests in parallel.
- Expensive multi-platform suites run once per batch instead of once per commit.
- Set `retry_exit_codes` so transient cluster blips retry with backoff instead of bisecting a healthy batch:

```toml
[[gates]]
name = "rbe-verify"
run = "bazel test --config=remote-exec --config=strict //..."
retry_exit_codes = [34, 36, 75]
max_retries = 2
summary_env = "MQ_SUMMARY_JSON"
```

## How local agents pick up landed commits

Linked Git worktrees share one `refs/remotes/origin/*` store. When `git mq drain` pushes `origin/main`, every local worktree sees the new commit immediately:

- New worktrees branched from `origin/main` start current automatically.
- Existing worktrees run `git mq sync` to rebase cleanly at any checkpoint.
- Set `[hooks] post_land` to notify long-running workers (`MQ_LANDED_JSON`) when shared files change.

## Remote mode (experimental)

By default, `git-mq` keeps `refs/mq/*` strictly local (`queue_sync = "local"`): `submit` and `claim` take milliseconds with zero network access, and only verified `main` commits are pushed to `origin`.

If you want agents on multiple machines (e.g., laptops or cloud devboxes) to feed one dedicated warm runner box through `origin`, opt into remote ref sync in `.mq.toml`:

```toml
[queue]
queue_sync = "remote"
```

- **What works today:** `submit`, `drain`, `retry`, `cancel`, and `claim` sync `refs/mq/queue/*`, `refs/mq/failed/*`, and atomic CAS `refs/mq/claimed/*` over `origin`, while still keeping `main` safe with `--force-with-lease`.
- **Trade-offs vs. local:** adds `~300–800 ms` SSH/HTTPS push latency on `submit`/`claim`, requires network access, and writes ephemeral `refs/mq/*` refs to `origin`. Submission metadata (`priority`, `--after`, `--session`) and `<= 2 KB` failure cards are still local-only today.
- **Where multi-machine could go:** See [PR #1](https://github.com/stefanpenner/git-mq/pull/1) for the full multi-machine RFC covering shared `refs/mq/meta/*` and `refs/mq/card/*`, failover `refs/mq/runner/lease`, LAN Git mirror scaling (`queue_remote`), and throughput math.

## Stacked worktrees (optional)

Repos that only want the merge queue can ignore this section completely — `git mq wt` is strictly opt-in and leaves zero state behind unless used.

When coordinating parallel agent worktrees or stacked branches (`b --from a`, diamond `c --from a --from b`), `git mq wt` adds TTL-leased worktrees, cut-point refs (`refs/mq/base/<name>`), lossless archiving (`refs/mq/archived/<name>`), and unified abandonment recovery:

```sh
git mq wt new auth --ttl 1800                       # create leased worktree in .worktrees/auth
git mq wt new api --from auth                       # stack on auth (auto-adds named DAG dep)
git mq wt new ui --from auth --from api             # diamond merge-base across multiple parents
git mq wt dag                                       # inspect live worktree + queue dependency DAG
git mq wt renew [name]                              # extend lease TTL (also auto-renewed by status/sync)
git mq wt adopt --scan                              # prune missing, reap landed clean, surface dirty as Claimable
git mq wt rm <name> --archive                       # snapshot staged/unstaged/untracked to refs/mq/archived/<name> first
```

Inside a leased worktree, `git mq sync` restacks via `git rebase --onto` against live parent tips (or target once landed), `git mq submit` enforces cut-point ancestry and auto-wires named DAG dependencies, `git mq drain` sweeps expired leases (auto-reaping empty ones and turning dirty/unlanded ones into `<= 2 KB` claimable cards for `git mq claim --next`) and auto-reaps clean worktrees once landed. Configure `[worktrees]` (`dir`, `default_ttl_secs`, `protect`) and `[hooks]` (`on_prune`, `on_abandon`) in `.mq.toml`.

## Formal verification

Core bisect, conservation, and truncation invariants are proved in Lean 4 (`formal/lean/MergeQueue.lean`, zero `sorry`).
Concurrency, `SIGKILL` recovery, non-blocking two-lock state updates, atomic CAS pushes, single-owner claim leases, the single-writer `pre-push` guard, and worktree lease lifecycle / DAG safety are model-checked in TLA+ (`formal/tla/MergeQueue.tla`, `ClaimLease.tla`, `StateLock.tla`, `PrePushGuard.tla`, `WorktreeLease.tla`).
Run `./formal/verify.sh` to check both.

## License

MIT. See [LICENSE](LICENSE).
