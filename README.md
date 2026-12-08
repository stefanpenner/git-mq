# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Git worktrees stop parallel coding agents from overwriting each other's files.
They do not stop those branches from colliding at `main`.

When ten, fifty, or a hundred agents work in parallel, integration becomes the bottleneck.
Either agents burn tokens polling builds, rebasing after races, and fighting over who pushes next.
Or they skip testing combined changes, and branches that pass alone break `main` together.

`git-mq` shifts the merge queue left, into Git itself.
An agent finishes a branch, runs `git mq submit`, and moves on.
One runner applies queued branches onto a single warm worktree, runs your test suite once for the batch, and pushes atomically to `main`.
If a batch fails, the runner bisects it, lands the passing branches, and quarantines the one commit that broke with a 2 KB JSON failure card (read by `git mq watch`, claimed by any fixer via `git mq claim --next`, or pushed to your harness via `[hooks] on_failure`).

## What changes in practice

- **Zero tokens spent on landing.** Agents commit and submit. Deterministic Rust code handles rebasing, batching, waiting, bisecting, and pushing.
- **One test run per batch.** Finished branches share one full build and test pass (batch size 4 by default, tunable to 16+ for large fleets) instead of running sequentially one commit at a time.
- **One warm build cache.** The runner reuses a single detached worktree, so incremental build graphs (Cargo, Bazel Skyframe, Turborepo) stay hot between batches.
- **Broken combinations never reach `main`.** When branch A passes alone, branch B passes alone, and A + B fails, bisect lands A, tests B on top of A, and quarantines B.
- **No duplicate repair work.** Fixer agents claim failures with an atomic Git compare-and-swap lease (`git mq claim --next`), so two agents never fix the same broken branch.
- **No extra service.** Queue state lives in Git refs (`refs/mq/queue/*`, `refs/mq/failed/*`, `refs/mq/claimed/*`). There is no server, no SQLite database, and no GitHub Enterprise requirement.

## Try it on your repo

### 1. Install and initialize

```sh
cargo install --git https://github.com/stefanpenner/git-mq
# Add --no-default-features to build without TUI dependencies.

cd /path/to/your/repo
git mq init                   # creates .mq.toml
```

### 2. Add five lines to `AGENTS.md`

Every `git mq` command outputs compact JSON automatically when stdout is not a TTY.
Add this block to your repo's `AGENTS.md` (and commit it with `.mq.toml`):

```text
1. Commit all changes in a clean worktree.
2. Run `git mq submit --name <slug>` to enqueue your branch.
3. Run `git mq watch <id>` if you need to wait for land or quarantine.
4. Run `git mq status` to check queue state and `behind_target` (run `git mq sync` to rebase).
5. Run `git mq claim --next --owner <agent>` to lease one failure card (<=2 KB), fix it, and run `git mq submit --replaces <id>` (or `git mq discard <id>`).
```

To expose the same commands to MCP clients (Codex, Claude Code, VS Code), run `git mq mcp`.

```sh
git add .mq.toml AGENTS.md && git commit -m "Enable git-mq" && git push
```

### 3. Drain and watch

Drain the queue whenever you want (from a shell, a hook, or a coordinator):

```sh
git mq drain --once --push    # test one batch, bisect if red, push atomically
git mq ui                     # watch the queue, bisect tree, and live logs
```

## Config (`.mq.toml`)

`git-mq` reads `.mq.toml` from the target branch commit, never from the candidate branch under test.
A candidate commit cannot weaken your checks to get itself merged.

```toml
[queue]
remote = "origin"
target_branch = "auto"
batch_size = 4
adaptive_batch = true
push_policy = "auto"

[[gates]]
name = "lint"
run = "cargo clippy --all-targets -- -D warnings"

[[gates]]
name = "test"
run = "cargo test"
needs = ["lint"]
paths = ["src/**", "tests/**", "Cargo.toml"]
retry_exit_codes = [75]
max_retries = 2
```

## Using a build or test compute cloud

If your repo uses Bazel RBE (Buildbarn, BuildBuddy, NativeLink), Buck2, `sccache`, or a remote test farm, `git-mq` pairs directly with it:

- The persistent worktree keeps your local analysis graph hot while remote workers execute compiles and tests in parallel.
- Set `retry_exit_codes` (for example `[34, 36, 75]` for Bazel gRPC/CAS blips) so transient cluster errors retry with backoff instead of bisecting a good batch.
- Expensive multi-platform gates (Linux, macOS, Windows) run once per batch instead of once per commit.

```toml
[queue]
target_branch = "master"
batch_size = 4
adaptive_batch = true

[[gates]]
name = "audit"
run = "bazel run --config=strict //tools:audit"

[[gates]]
name = "rbe-verify"
run = "bazel test --config=remote-exec --config=strict //..."
needs = ["audit"]
timeout_secs = 1800
summary_env = "MQ_SUMMARY_JSON"
retry_exit_codes = [34, 36, 75]
max_retries = 2
```

## How local agents pick up landed commits

- Linked Git worktrees share one `refs/remotes/origin/*` store. When `git mq drain` fetches or pushes `origin/main`, every local worktree sees the new commit immediately.
- New worktrees created from `origin/main` start current automatically.
- Existing worktrees can run `git mq sync` at any checkpoint to rebase cleanly onto the latest target.
- Set `[hooks] post_land` if you want a script to notify long-running workers with `MQ_LANDED_JSON` when a landing touches shared files.

## Terminal UI (`git mq ui`)

`git mq ui` attaches to `state.json` and `events.jsonl` without disturbing running checks.

Keys: `d` drain once, `p` pause/resume, `b` bisect tree, `l` live gate log, `f` failure card, `r` retry, `x` discard, `y` copy repro command, `Enter` commit diff, `q` quit.

## Formal verification

Core algorithms are proved in Lean 4 (`formal/lean/MergeQueue.lean`, zero `sorry`): bisect termination and call bound, exact item conservation, monotonic soundness, semantic-conflict safety, and UTF-8 truncation bounds.

Concurrency and crash recovery are model-checked in TLA+ (`formal/tla/MergeQueue.tla` and `formal/tla/ClaimLease.tla`): `flock` exclusion, `SIGKILL` crashes, atomic CAS pushes, trusted config reads, `--after` dependencies, single-owner claim leases, TTL takeover, and liveness.

```sh
./formal/verify.sh
```

## License

MIT. See [LICENSE](LICENSE).
