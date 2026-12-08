# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Local PRs, stacked worktrees, and a merge queue in Git refs, for coding agents.

GitHub PRs, stacked diffs, and cloud merge queues work well for humans. They break down when local agents push branches all day: cold runners take minutes per PR, CI credits disappear, and agents burn context polling logs.

`git-mq` moves that loop into local Git refs (`refs/mq/*`) on one warm worktree. Only verified `main` hits `origin`.

| Cloud workflow | Local workflow (`git-mq`) |
|---|---|
| Open a PR, wait for cold CI (5–15 min) | `git mq submit` (local ref, ~50 ms conflict check) |
| Stacked PRs | `git mq worktree new api --from auth` (stacked worktree, lands in order) |
| GitHub Merge Queue | `git mq drain` (batches 4–16+ branches on 1 warm worktree) |
| Poll CI logs, clean up stale branches | `<= 2 KB` failure cards (`git mq claim`), worktrees cleaned up on land |

Measured on a 400-target Linux + Windows Rust/Bazel repo: cold CI took 5–15 min per PR; `git-mq` with Bazel RBE verified a 4-branch batch in 2–90 s (`< 2 s` on warm cache hits).

## Try it

### 1. Install and initialize

```sh
cargo install --git https://github.com/stefanpenner/git-mq   # --no-default-features skips the TUI
cd /path/to/your/repo
git mq init
git mq hook install                                          # block direct pushes to main
```

### 2. Wire your agents (`AGENTS.md` or MCP)

Commands emit JSON automatically when stdout is not a TTY. Add this to `AGENTS.md` (and export `MQ_OWNER` / `MQ_SESSION` if you want failure cards to link back to the agent session):

```text
1. Commit your changes in a clean worktree.
2. Run `git mq submit --name <slug>` (checks conflicts in ~50 ms and queues the commit; pass `--drain` to kick off a background drain).
3. Run `git mq watch <id>` if you need to wait for land or quarantine.
4. Run `git mq status` and `git mq sync` to stay rebased on `main`.
5. Run `git mq claim --next --owner <agent>` to pick up a `<= 2 KB` failure card, then `git mq submit --replaces <id>` or `git mq discard <id>`.
```

For MCP clients (Codex, Claude Code, VS Code), run `git mq mcp`. Commit `.mq.toml` and `AGENTS.md` to your target branch.

### 3. Drain and inspect

```sh
git mq drain --once --push    # verify a batch, bisect failures, push green main
git mq ui                     # TUI: d drain, p pause, b bisect, l logs, f failure, r retry, x discard
```

## Stacked worktrees (optional)

If you manage worktrees yourself, skip this. `git mq worktree` (short alias: `git mq wt`) does nothing unless you use it.

For stacked branches or agent checkouts that tend to pile up on disk, `git mq worktree` tracks worktrees as TTL leases with a landing DAG by workspace name:

```sh
git mq worktree new auth --ttl 1800               # create leased worktree
git mq worktree new api --from auth               # stack on auth (implies --after auth)
git mq worktree new ui --from auth --from api     # diamond merge-base across both parents
git mq worktree dag                               # show live worktree + queue DAG
git mq worktree renew [name]                      # extend lease TTL (also renewed by status/sync)
git mq worktree adopt --scan                      # reap landed worktrees, turn dirty ones into claimable cards
git mq worktree rm <name> --archive               # snapshot to refs/mq/archived/<name>, then delete worktree
```

How it fits together:
- Each leased worktree pins its commit boundary at `refs/mq/base/<name>`, so `git mq sync` rebases via `--onto` even when a parent runs `amend` or `git reset`.
- `git mq submit` checks that `refs/mq/base/<name>` is still an ancestor of `HEAD` and wires `--after` from the lease DAG.
- When a commit lands, `git mq drain` removes the clean worktree automatically and runs `[hooks] on_prune` (handy for dropping Bazel/Cargo caches).
- When a lease expires, empty worktrees are reaped; worktrees with uncommitted or unlanded work become `<= 2 KB` cards in the same `git mq claim --next` queue.

## When a batch fails

1. `git-mq` binary-bisects the batch, lands every passing branch onto `main`, and isolates the commit that broke.
2. The bad commit moves to `refs/mq/failed/<id>` with a `<= 2 KB` JSON card: failing gate, repro command, error tail, and the submitter's `MQ_OWNER` / `MQ_SESSION`.
3. `[hooks] on_fail` can wake the original session, or another agent can take an exclusive TTL lease with `git mq claim --next --owner <agent>`.
4. The fixer runs `git mq submit --replaces <id>` or `git mq discard <id>`, clearing the failure ref and claim.

## Config (`.mq.toml`)

`git-mq` reads `.mq.toml` from the target branch commit, so a candidate branch cannot weaken checks to get itself merged.

```toml
[queue]
target_branch = "auto"
batch_size = 4
adaptive_batch = true
auto_drain = false      # true: spawn a background drain on submit when idle
direct_push = "block"   # "block" (default), "block_during_drain", or "allow"

[worktrees]             # optional (only used by `git mq worktree`)
dir = ".worktrees"
default_ttl_secs = 1800
protect = []

[[gates]]
name = "lint"
run = "cargo clippy --all-targets -- -D warnings"

[[gates]]
name = "test"
run = "cargo test"
needs = ["lint"]
paths = ["src/**", "tests/**", "Cargo.toml"]
```

### Single-writer `pre-push` hook

`git mq hook install` writes a shim to `<git-common-dir>/hooks/pre-push` (shared by all linked worktrees). `git mq hook uninstall` removes it.

- Direct pushes to `main` are rejected; feature branches and `refs/mq/*` pass through.
- `git mq drain` passes through automatically from the MQ worktree while holding `DrainLock`.
- For break-glass pushes when no drain is running, set `GIT_MQ_ALLOW_DIRECT_PUSH=1` (`GIT_MQ_FORCE_DIRECT_PUSH=1` overrides an active drain).

## Build farms (Bazel RBE, Buck2, remote test clusters)

Gates are shell commands, so you can point a gate at a remote build cluster:

```toml
[[gates]]
name = "rbe-verify"
run = "bazel test --config=remote-exec --config=strict //..."
retry_exit_codes = [34, 36, 75]
max_retries = 2
summary_env = "MQ_SUMMARY_JSON"
```

The persistent runner worktree keeps the local Bazel/Buck analysis graph warm, runs multi-platform suites once per batch instead of once per commit, and retries transient cluster errors instead of bisecting a healthy batch.

## Syncing local worktrees

Linked Git worktrees share one `refs/remotes/origin/*` store. After `git mq drain` pushes `origin/main`:
- New worktrees start current automatically.
- Existing worktrees rebase with `git mq sync`.
- `[hooks] post_land` receives `MQ_LANDED_JSON` if you want to notify long-running workers.

## Remote mode (experimental)

By default (`queue_sync = "local"`), `refs/mq/*` stays local: `submit` and `claim` take milliseconds offline, and only `main` is pushed to `origin`.

To let agents on multiple machines feed one runner through `origin`, set `queue_sync = "remote"` under `[queue]`. `submit`, `drain`, `retry`, `cancel`, and `claim` will sync `refs/mq/{queue,failed,claimed}/*` over `origin`. Trade-off: adds ~300–800 ms push latency, writes ephemeral `refs/mq/*` refs to `origin`, and metadata/failure cards are still local-only. See [PR #1](https://github.com/stefanpenner/git-mq/pull/1) for the multi-machine RFC.

## Formal verification

- **Lean 4** (`formal/lean/MergeQueue.lean`, zero `sorry`): bisect, conservation, and truncation proofs.
- **TLA+** (`formal/tla/`): model-checked specs for `MergeQueue`, `ClaimLease`, `StateLock`, `PrePushGuard`, and `WorktreeLease`.

Run `./formal/verify.sh` to check both.

## License

MIT. See [LICENSE](LICENSE).
