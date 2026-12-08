# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Git worktrees stop parallel coding agents from overwriting each other's files.
They do not stop those branches from colliding at `main`.

When ten, fifty, or a hundred agents work in parallel, integration becomes the bottleneck.
Agents either stall rebasing and fighting to push, or skip combined checks and break `main`.

GitHub Actions and GitHub Merge Queue run late, on cold ephemeral VMs behind PRs and cloud queues.
At dozens of commits per hour, cold runners and PR round-trips choke throughput and rack up CI cost.

`git-mq` is a fast, low-cost merge queue built directly on Git refs.
An agent finishes a branch, runs `git mq submit`, and moves on.
One runner replays queued branches onto a single warm worktree, verifies the batch once (locally or on your build farm), and pushes atomically to `main`.
If a batch fails, it bisects the batch, lands the passing branches, and quarantines the one commit that broke with a 2 KB JSON failure card.

## Impact

| | GHA + GitHub Merge Queue | `git-mq` (local) | `git-mq` + build farm (RBE / Buck2) |
|---|---|---|---|
| **Build & test runner** | Cold ephemeral VM + cache restore | **One super-warm worktree** | **Warm local graph + parallel remote workers** |
| **Checks per 4-branch batch** | 4× PR CI + queue re-run | **1× incremental run** | **1× parallel farm run** *(seconds when warm)* |
| **Cost & infrastructure** | PRs, GHA minutes, paid MQ tier | **Git refs only** (free, local) | **Git refs + your existing cluster** |
| **Broken combinations on `main`** | Blocked | **Blocked** (auto-bisect) | **Blocked** (auto-bisect) |
| **Failure handoff** | Remote CI logs (MBs) | **`<= 2 KB` JSON card + repro** | **`<= 2 KB` JSON card + repro** |
| **Duplicate repair work** | Manual / ad hoc | **Atomic Git CAS lease** (`claim --next`) | **Atomic Git CAS lease** (`claim --next`) |
| **Bonus: agent tokens spent landing** | Polling, rebasing, reading CI logs | **0** (`submit` and move on) | **0** |

*Measured on a 400-target Linux + Windows Rust/Bazel monorepo:* cold CI takes 5–15 min per PR; `git-mq` on one warm worktree with Bazel RBE verifies a 4-branch batch in **2–90 s** (`< 2 s` on warm cache hits).

## Try it

### 1. Install and init

```sh
cargo install --git https://github.com/stefanpenner/git-mq   # --no-default-features skips the TUI
cd /path/to/your/repo
git mq init
```

### 2. Wire your agents (`AGENTS.md` or MCP)

Every command outputs compact JSON automatically when stdout is not a TTY. Add this to `AGENTS.md`:

```text
1. Commit all changes in a clean worktree.
2. Run `git mq submit --name <slug>` to enqueue your branch.
3. Run `git mq watch <id>` if you need to wait for land or quarantine.
4. Run `git mq status` to check `behind_target` and run `git mq sync` to rebase.
5. Run `git mq claim --next --owner <agent>` to claim a failure card (<=2 KB), fix it, and run `git mq submit --replaces <id>` (or `git mq discard <id>`).
```

For MCP clients (Codex, Claude Code, VS Code), run `git mq mcp`. Commit `.mq.toml` and `AGENTS.md` to your target branch.

### 3. Drain and inspect

```sh
git mq drain --once --push    # test one batch, bisect if red, push atomically
git mq ui                     # live TUI: d drain, p pause, b bisect, l logs, f failure, r retry, x discard
```

## Config (`.mq.toml`)

`git-mq` always reads `.mq.toml` from the target branch commit, so a candidate branch cannot weaken your checks.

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

## Bonus: compute clouds (Bazel RBE, Buck2, remote test farms)

`git-mq` pairs naturally with remote execution:

- The warm runner worktree keeps your local analysis graph hot while remote workers run builds and tests in parallel.
- Expensive multi-platform suites run once per batch instead of once per commit.
- Set `retry_exit_codes` so transient cluster blips retry instead of bisecting a healthy batch:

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

## Formal verification

Core bisect, conservation, and truncation invariants are proved in Lean 4 (`formal/lean/MergeQueue.lean`, zero `sorry`).
Concurrency, `SIGKILL` recovery, atomic CAS pushes, and single-owner claim leases are model-checked in TLA+ (`formal/tla/MergeQueue.tla`, `ClaimLease.tla`).
Run `./formal/verify.sh` to check both.

## License

MIT. See [LICENSE](LICENSE).
