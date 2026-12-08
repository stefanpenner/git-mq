# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Cloud merge queues were built for PR workflows on ephemeral CI. High-frequency agent fleets need one inside Git.**

GitHub Actions and GitHub Merge Queue handle hundreds of PRs a day for human teams.
Each landing still pays for a PR, a cloud queue wait, a cold VM boot, a checkout, and a cache restore.
When ten, fifty, or hundreds of agents produce bursts of small commits all day, that per-landing overhead and CI bill dominate everything.

`git-mq` moves the merge queue down into Git itself (`refs/mq/*`):

- **Coordinate locally at Git speed.** Agents run `git mq submit` in under 1 second, lease failures with an atomic Git compare-and-swap (`git mq claim --next`), and share fetched refs across linked worktrees.
- **Keep one runner permanently warm.** One detached worktree stays on disk, so Cargo, Bazel Skyframe, or Turborepo caches stay hot across batches.
- **Scale out on your build farm.** Point a gate at Bazel RBE, Buck2, or a remote test cluster. Batches of 4 to 16+ branches share one parallel multi-platform run instead of starting separate cold VMs.
- **Keep `main` green.** If a batch fails, `git-mq` bisects it, lands every passing branch, and quarantines only the culprit with a `<= 2 KB` JSON failure card.

| | GitHub Actions + Merge Queue | `git-mq` (local) | `git-mq` + build farm |
|---|---|---|---|
| **Overhead per landing** | 1–5 min (PR, queue, cold VM, cache restore) | **`< 1 s`** (warm worktree on disk) | **`< 2 s`** (warm build graph) |
| **Verify a batch (4–16+ branches)** | Separate PR CI + queue re-runs | **1 incremental local run** | **1 parallel farm run** (2–90 s) |
| **Cost & infrastructure** | PRs, CI runner minutes, paid MQ tier | **$0** (Git refs only) | **Your existing build cluster** |
| **Bonus: agent landing overhead** | Remote PR polling + multi-MB CI logs | **0 tokens spent landing** | **0 tokens spent landing** |

*Measured on a 400-target Linux + Windows Rust/Bazel repo:* cold CI takes 5–15 min per PR. `git-mq` on one warm worktree with Bazel RBE verifies a 4-branch batch in **2–90 s** (`< 2 s` on warm cache hits).

## Try it

### 1. Install and initialize

```sh
cargo install --git https://github.com/stefanpenner/git-mq   # --no-default-features skips the TUI
cd /path/to/your/repo
git mq init
```

### 2. Wire your agents (`AGENTS.md` or MCP)

Every command outputs compact JSON automatically when stdout is not a TTY.
Add these five lines to `AGENTS.md`:

```text
1. Commit all changes in a clean worktree.
2. Run `git mq submit --name <slug>` to enqueue your branch.
3. Run `git mq watch <id>` if you need to wait for land or quarantine.
4. Run `git mq status` to check `behind_target` and run `git mq sync` to rebase.
5. Run `git mq claim --next --owner <agent>` to claim a failure card (<=2 KB), fix it, and run `git mq submit --replaces <id>` (or `git mq discard <id>`).
```

For MCP clients (Codex, Claude Code, VS Code), run `git mq mcp`.
Commit `.mq.toml` and `AGENTS.md` to your target branch.

### 3. Drain and inspect

```sh
git mq drain --once --push    # test one batch, bisect if red, push atomically
git mq ui                     # live TUI: d drain, p pause, b bisect, l logs, f failure, r retry, x discard
```

## Config (`.mq.toml`)

`git-mq` always reads `.mq.toml` from the target branch commit.
A candidate branch cannot weaken your checks to get itself merged.

```toml
[queue]
target_branch = "auto"
batch_size = 4
adaptive_batch = true

[[gates]]
name = "lint"
run = "cargo clippy --all-targets -- -D warnings"

[[gates]]
name = "test"
run = "cargo test"
needs = ["lint"]
paths = ["src/**", "tests/**", "Cargo.toml"]
```

## Scaling with a build farm (Bazel RBE, Buck2, remote test farms)

`git-mq` pairs directly with remote execution:

- The warm runner worktree keeps your local analysis graph hot while remote workers run builds and tests in parallel.
- Expensive multi-platform suites run once per batch instead of once per commit.
- Set `retry_exit_codes` so transient cluster errors retry instead of bisecting a healthy batch:

```toml
[[gates]]
name = "rbe-verify"
run = "bazel test --config=remote-exec --config=strict //..."
retry_exit_codes = [34, 36, 75]
max_retries = 2
summary_env = "MQ_SUMMARY_JSON"
```

## How local agents pick up landed commits

Linked Git worktrees share one `refs/remotes/origin/*` store.
When `git mq drain` pushes `origin/main`, every local worktree sees the new commit immediately:

- New worktrees branched from `origin/main` start current automatically.
- Existing worktrees run `git mq sync` to rebase cleanly at any checkpoint.
- Set `[hooks] post_land` to notify long-running workers (`MQ_LANDED_JSON`) when shared files change.

## Formal verification

Core bisect, conservation, and truncation invariants are proved in Lean 4 (`formal/lean/MergeQueue.lean`, zero `sorry`).
Concurrency, `SIGKILL` recovery, atomic CAS pushes, and single-owner claim leases are model-checked in TLA+ (`formal/tla/MergeQueue.tla`, `ClaimLease.tla`).
Run `./formal/verify.sh` to check both.

## License

MIT. See [LICENSE](LICENSE).
