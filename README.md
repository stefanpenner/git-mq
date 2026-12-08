# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**A fast, local merge queue stored in Git refs.**

Running parallel coding agents across Git worktrees solves file conflicts, not integration.
You either let agents race to rebase and push directly to `main` (and watch two green branches break each other), or you route every branch through PRs and GitHub Actions — where cold runners, cache restores, and cloud queue waits add minutes and CI cost to every landing.

`git-mq` runs the merge queue where your code already lives, scaling cleanly from a handful of agents to a large fleet:

- **Queue state lives in Git (`refs/mq/*`).** No database, no hosted service, no PR ceremony.
- **One warm worktree runs the checks.** Incremental build caches stay hot between batches instead of starting cold on ephemeral VMs.
- **Easy to back with a build farm.** Gates are plain shell commands — point one at Bazel RBE, Buck2, or a remote test cluster so a whole batch of branches shares one parallel, multi-platform run.
- **Speculative batching with auto-bisect.** Passing branches land together in one atomic push; a bad commit gets isolated without blocking its siblings.

| | GitHub Actions + Merge Queue | `git-mq` |
|---|---|---|
| **Landing overhead** | minutes | **ms – seconds** |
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
```

### 2. Wire your agents (`AGENTS.md` or MCP)

Every command outputs compact JSON automatically when stdout is not a TTY. Add these five lines to `AGENTS.md` (and set `MQ_OWNER` / `MQ_SESSION` in your harness if you want failure cards to carry submitter session provenance):

```text
1. Commit all changes in a clean worktree.
2. Run `git mq submit --name <slug>` to enqueue your branch.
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
queue_sync = "local"     # "local" (default) or "remote"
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

## Local vs. remote queue sync (`queue_sync`)

In both modes, `git mq drain --push` fetches `origin/main` and pushes verified commits to `origin/main` atomically with `--force-with-lease`. The `queue_sync` setting controls only where ephemeral `refs/mq/*` scratch refs live:

| Mode | Pros | Cons |
|---|---|---|
| **`queue_sync = "local"`** *(default)* | `~15 ms` submits and claims (zero network); works offline; zero `refs/mq/*` noise or rate-limit burn on GitHub; still pushes verified `main` to `origin`. | Queue and claim refs live on one machine — other machines cannot see queued items or claim failures. |
| **`queue_sync = "remote"`** *(opt-in)* | Agents on laptops, cloud devboxes, or teammates can submit into one shared queue drained by a dedicated warm runner box; atomic Git CAS claims work across machines. | Adds `~300–800 ms` SSH/HTTPS push latency on `submit`/`claim`, requires network access, and writes ephemeral `refs/mq/*` refs to `origin`. |

See [docs/MULTI_MACHINE.md](docs/MULTI_MACHINE.md) for the full multi-machine architecture (shared metadata/failure cards and multi-runner failover leases).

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

## Formal verification

Core bisect, conservation, and truncation invariants are proved in Lean 4 (`formal/lean/MergeQueue.lean`, zero `sorry`).
Concurrency, `SIGKILL` recovery, non-blocking two-lock state updates, atomic CAS pushes, and single-owner claim leases are model-checked in TLA+ (`formal/tla/MergeQueue.tla`, `ClaimLease.tla`, `StateLock.tla`).
Run `./formal/verify.sh` to check both.

## License

MIT. See [LICENSE](LICENSE).
