# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Shift merge queues left.**

`git-mq` is a zero-token, git-native, formally verified merge queue for parallel coding agents and humans.
It stores queue state in Git refs (`refs/mq/*`).
It tests candidate commits in batches on one persistent warm worktree.
It bisects failures automatically and pushes passing commits atomically to your target branch.

```text
  agent worktrees ──► git mq submit ──► refs/mq/queue/*
                                               │
                                    git mq drain --once
                                               │
                           [warm worktree + DAG gates from target .mq.toml]
                                     ├── PASS ──► git push --atomic target
                                     └── FAIL ──► binary bisect ──► land good, quarantine culprit (<=2 KB failure.json)
```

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

## Agent Contract

Add these five lines to `AGENTS.md`.
Every command writes compact JSON when stdout is not a TTY.

```text
1. Commit all changes in a clean worktree.
2. Run `git mq submit --name <slug>` to enqueue your commit.
3. Run `git mq watch <id>` to wait for land or quarantine.
4. Run `git mq status` to read queue state and `next_action`.
5. Run `git mq failures --latest` to read a <=2 KB failure card with `retry_command`.
```

Run `git mq mcp` to expose queue tools over stdio JSON-RPC 2.0.
The server provides `mq_submit`, `mq_status`, `mq_failures`, `mq_stats`, `mq_retry`, and `mq_cancel`.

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

```sh
./formal/verify.sh
```

## License

MIT. See [LICENSE](LICENSE).
