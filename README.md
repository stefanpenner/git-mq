# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Shift merge queues left.**

Git worktrees let parallel coding agents write code without overwriting each other's files, but every branch still collides at `main`.
Without a local merge queue, teams pay in two ways: agents burn tokens polling builds, rebasing, and coordinating merge slots — or two branches that pass alone break `main` when combined.
`git-mq` moves the merge queue left, directly into Git (`refs/mq/*`).
Each agent commits, runs `git mq submit`, and moves to its next task.
One zero-token Rust runner stacks batches in a persistent warm worktree, runs your gates once, bisects failures automatically, and pushes passing work atomically.

```text
  agent worktrees ──► git mq submit ──► refs/mq/queue/*
                                               │
                                    git mq drain --once --push
                                               │
                           [warm worktree + DAG gates from target .mq.toml]
                                     ├── PASS ──► git push --atomic target
                                     └── FAIL ──► binary bisect ──► land good, quarantine culprit (<=2 KB failure.json)
```

## Impact: Without vs. With `git-mq`

| Dimension | Without `git-mq` | With `git-mq` |
|---|---|---|
| **LLM tokens spent landing** | High — boss/worker agents poll logs, negotiate locks, and re-rebase on races. | **Zero** — agents run `git mq submit` and stop; deterministic code owns landing. |
| **Full test runs per 4 branches** | 4 sequential runs (or broken `main` when skipped). | **1 batched run** on the combined result. |
| **Build cache warmth** | Cold analysis cache in every ephemeral worktree or cloud runner. | **1 persistent warm worktree** reuses incremental build graphs across batches. |
| **Semantic conflicts (`A` passes, `B` passes, `A+B` breaks)** | Breaks `main` after merge. | Caught before push; bisect lands `A` and quarantines `B` cleanly. |
| **Failure handoff to agents** | Agent tails multi-MB logs to guess what broke. | Emits one `<=2 KB` `failure.json` with `failing_gate`, `repro_cmd`, and `retry_command`. |
| **Infrastructure required** | Hosted SaaS, GitHub App, Enterprise plan, or local SQLite DB. | **None** — single Rust binary + Git refs (`refs/mq/*`). |

## Install and Quickstart

```sh
cargo install --git https://github.com/stefanpenner/git-mq
# Add --no-default-features for a headless CLI without TUI dependencies.

git mq init                     # Write .mq.toml
git mq submit --name fix-auth   # Pin HEAD and enqueue the commit
git mq drain --once --push      # Test a batch, bisect faults, push atomically
git mq ui                       # Open the live terminal dashboard
```

## Configuration (`.mq.toml`)

`git-mq` loads `.mq.toml` from the trusted target branch commit.
Candidate branches cannot weaken your verification gates.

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

## Bonus: Pairing With a Build/Test Compute Cloud

If you use a remote build and test fabric — such as Bazel RBE (Buildbarn, BuildBuddy, NativeLink), Buck2, Turborepo Remote Cache, or `sccache` — `git-mq` acts as its zero-token admission controller:

- **Warm local graph + parallel remote workers:** The persistent worktree keeps local analysis caches (such as Bazel Skyframe) hot between batches while remote workers fan out compiles and tests in parallel.
- **Transient cluster errors never blame code:** Configure `retry_exit_codes` (for example Bazel exits `34` and `36` for transient gRPC/CAS blips) so `git-mq` retries with backoff instead of bisecting a healthy batch.
- **Amortize expensive multi-platform gates:** Cross-platform Linux, macOS, and Windows RBE suites run once per 4-branch batch instead of once per agent commit.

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

## Agent Contract

Add these five lines to `AGENTS.md`.
Every command writes compact JSON when stdout is not a TTY.

```text
1. Commit all changes in a clean worktree.
2. Run `git mq submit --name <slug>` to enqueue your commit.
3. Run `git mq watch <id>` to wait for land or quarantine.
4. Run `git mq status` to read queue state, `behind_target`, and `next_action` (run `git mq sync` to rebase).
5. Run `git mq claim --next --owner <agent>` to atomically lease one failure card (`<=2 KB`), fix it, and run `git mq submit --replaces <id>` (or `git mq discard <id>`).
```

Run `git mq mcp` to expose queue tools over stdio JSON-RPC 2.0.
The server provides `mq_submit`, `mq_status`, `mq_sync`, `mq_claim`, `mq_failures`, `mq_stats`, `mq_retry`, and `mq_cancel`.

## How Local Agents Pick Up Landed Changes

- **Shared `.git` across linked worktrees:** All linked Git worktrees share one `refs/remotes/origin/*` store. When `git mq drain` fetches or pushes `origin/main`, every local worktree sees the new target commit immediately with zero extra network calls.
- **Fresh worktrees start current:** Starting each task in a fresh worktree off `origin/main` includes every landed commit automatically.
- **Automatic cherry-pick on drain:** Short-lived agents do not need to rebase before submitting; `git mq drain` applies their commits onto the latest target tip.
- **One-command sync (`git mq sync`):** `git mq status` reports `behind_target` for the current worktree. Run `git mq sync` at any checkpoint to rebase cleanly onto the latest target (or abort cleanly with conflicting file names as JSON).
- **Event-driven wakeups (`[hooks] post_land`):** Configure `post_land` to notify active long-running workers with `MQ_LANDED_JSON` (`target_branch`, `sha`, `items`) only when an upstream landing changes their area.

## Human TUI

Run `git mq ui` to watch the queue in real time.
The dashboard attaches to `state.json` and `events.jsonl` without interrupting active runs.

- `d` drains one batch.
- `p` pauses or resumes the queue.
- `b` opens the live bisect tree.
- `l` tails live gate logs.
- `f` opens the `<=2 KB` `failure.json` card.
- `r` retries a quarantined item.
- `x` cancels a queued item.
- `y` copies the reproduction command.
- `Enter` shows the commit diff.
- `q` exits the dashboard.

## Formal Verification

`formal/lean/MergeQueue.lean` proves core algorithms in Lean 4 with zero `sorry`.
Proofs cover bisect termination, item conservation, monotonic soundness, semantic-conflict safety, and UTF-8 bounds.

`formal/tla/MergeQueue.tla` checks concurrency and crash safety in TLC.
The model checks `flock` exclusion, `SIGKILL` crashes, atomic pushes, trusted config reads, `--after` dependencies, and liveness.

`formal/tla/ClaimLease.tla` checks multi-agent failure claims in TLC.
The model proves at most one active fixer holds a lease per failure, stale fixers cannot overwrite stolen leases, and TTL expiry guarantees recovery after a fixer crash.

```sh
./formal/verify.sh
```

## License

MIT. See [LICENSE](LICENSE).
