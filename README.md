# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Git worktrees stop parallel coding agents from overwriting each other's files.
They do not stop those branches from colliding at `main`.

When ten, fifty, or a hundred agents work in parallel, integration becomes the bottleneck.
Either agents burn tokens rebasing, polling builds, and fighting to push.
Or they skip testing combined changes, and branches that pass alone break `main` together.

GitHub Actions and GitHub Merge Queue run after the fact, on cold remote runners behind PRs and cloud queues.
When agents land dozens of commits an hour, waiting on PRs and cold CI stalls the fleet and burns tokens polling remote logs.

`git-mq` moves the merge queue left, into Git itself.
An agent finishes a branch, runs `git mq submit`, and moves on.
One runner applies queued branches onto a single warm worktree, runs your checks once for the batch, and pushes atomically to `main`.
If a batch fails, it bisects the batch, lands the passing branches, and quarantines the one commit that broke with a 2 KB JSON failure card.

## Impact

- **Zero agent tokens spent landing.** Deterministic Rust handles rebasing, batching, bisecting, and pushing.
- **One test run per batch.** Finished branches share one build and test pass (`batch_size = 4` by default, tunable to `16+`).
- **One warm build cache.** Reusing a single detached worktree keeps Cargo, Bazel, or Turborepo caches hot.
- **No broken combinations on `main`.** If A passes alone, B passes alone, and A + B fails, bisect lands A and quarantines B.
- **No duplicate repair work.** Fixer agents lease failures with an atomic Git compare-and-swap (`git mq claim --next`), or `[hooks] on_failure` routes the card to your harness.
- **No server or PRs.** Queue state lives in Git refs (`refs/mq/*`).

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
