# git-mq - the git-native merge-queue

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Thousands of PRs/hr with ~40 ms merge-queue overhead.

- **On your laptop:** Run parallel coding agents in reused worktrees, submit commits with `git mq submit --wait`.
- **With a build cluster:** Scale compile and test compute horizontally across remote workers while sharing one build cache.
- **On Github:** Sandbox untrusted PRs in disposable Firecracker microVMs and drive merges from GitHub's Approve and Enable auto-merge buttons.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/flow-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/flow-light.svg">
  <img alt="git-mq workflow: side-by-side command comparison from standard Git (checkout -b, commit, push PR, pull --rebase) to git-mq (wt new + cd, unchanged commit, submit --wait, sync) above a single-host pipeline with agent worktrees, git-mq drain, warm worktree, optional remote build cluster and cache, origin/main atomic push, and <= 2 KB failure cards" src="docs/flow-light.svg" width="1060">
</picture>

## Quick start

```sh
cargo install --git https://github.com/stefanpenner/git-mq   # --no-default-features skips the TUI
cd /path/to/your/repo
git mq init                                                  # writes .mq.toml (auto_drain = true)
git mq hook install                                          # blocks direct pushes to main
```

From any worktree or branch:

```sh
git mq submit --wait          # enqueue and block until landed (exit 0) or quarantined (exit 1)
git mq submit                 # non-blocking enqueue (~50 ms); follow with `git mq watch <id>` for stacks
git mq drain --once --push    # verify next batch, bisect failures, push passing main
git mq impact <refA> [refB]   # show affected/verify targets and whether two refs conflict
git mq stats                  # print throughput, latency buckets, and impact metrics
git mq ui                     # live dashboard
```

After `drain` updates `origin/main`, `git mq sync` rebases linked worktrees onto the new tip and triggers `[hooks] post_land`.

## Live dashboard (`git mq ui`)

The dashboard follows submissions from **Worktrees → Queued → Verifying → Landed**. Quarantined jobs appear below the stages. A brief notice shows observed moves, and the selection follows a submitted worktree into the queue. Use `←/→` to jump between occupied stages and `↑/↓` to select jobs. At widths below 72 columns the board collapses to a list.

The BEP panel follows the selected submission. It shows progress for the entire batch, including skipped targets, test attempts, cache hits and recent errors. If the selection has no recorded batch, the panel says so. Press `g` to jump to a verifying submission or the most recent landing. Use `B` for BEP details, `t` for a waterfall timeline, `s` to change its sort order and `L` for gate output. Scroll the BEP pane with the mouse wheel or `PgUp` and `PgDn`. In the expanded view, `↑` and `↓` (or `k` and `j`) move one line, `Home` returns to live updates and `End` jumps to the oldest result. The pane retains the latest 4,096 test attempts and 256 errors. In Rex, press `o` inside the log to follow it in a separate pane, or inside the timeline to open an available trace viewer.

Use `1–5` to choose Dashboard, Queue, Worktrees, Recent or Backlog. Recent shows the latest 15 matching landings. The hourly graph uses five-minute intervals, newest on the right. Press `/` to filter, `i` to expand details, and `Enter` to inspect the failure, live verification, activity or diff. Press `?` for shortcuts, `Esc` to go back and `q` to quit.

Set `GIT_MQ_UI_READ_ONLY=1 git mq ui` to disable queue and worktree mutations from the keyboard in all layouts. Press `v` to cycle through the overview, the swimlanes shown below and the classic split view.

<img alt="Animated demo of git mq ui showing Mission Control Swimlanes stepping across ACTIVE worktrees, VERIFYING batch #42, LANDED commits, OPEN/FAIL items, the Decisions overlay, and toggling to the Classic 2-column view" src="docs/ui-demo.svg" width="974">

## Per-SHA Artifact Storage & Incremental Verification (`bazel-delta`)

Every `[[gates]]` verify command receives persistent per-SHA artifact directories under `<git-common-dir>/mq/local-blob/<sha>/` (auto-created before each gate runs and automatically LRU-pruned to the 50 most recent SHA directories on land):

- `MQ_BASE_SHA` — exact `origin/main` tip commit SHA the speculative batch is stacked on.
- `MQ_HEAD_SHA` — speculative batch `HEAD` commit SHA being verified.
- `MQ_LOCAL_BLOB_DIR` — persistent `<git-common-dir>/mq/local-blob` root directory.
- `MQ_BASE_LOCAL_BLOB_DIR` — `<git-common-dir>/mq/local-blob/<MQ_BASE_SHA>` (read-only base artifacts).
- `MQ_HEAD_LOCAL_BLOB_DIR` — `<git-common-dir>/mq/local-blob/<MQ_HEAD_SHA>` (writable artifacts for this batch, e.g. `bazel-delta.bdlt`, `verify.json`, `perf.json`).
- `MQ_SNAPSHOT_DIR` — backwards-compatible `<git-common-dir>/mq/snapshots` directory.

**1-command `bazel-delta` workflow:**

```bash
bazel-delta diff --git-mq
```

`bazel-delta diff --git-mq` reads `$MQ_BASE_LOCAL_BLOB_DIR/bazel-delta.bdlt`, computes the exact affected targets for `$MQ_HEAD_SHA`, and writes `$MQ_HEAD_LOCAL_BLOB_DIR/bazel-delta.bdlt` so the next batch in the queue inherits a warm base snapshot with **zero extra base-branch queries**.

**Impact & Reasoning:** Cuts merge-gate latency from minutes to seconds on localized changes. Because `git-mq` is the single writer to `main` and always rebases each speculative batch onto the latest `MQ_BASE_SHA`, chaining per-SHA artifact directories (`MQ_BASE_LOCAL_BLOB_DIR` → `MQ_HEAD_LOCAL_BLOB_DIR`) preserves **transitive soundness** without sacrificing speculative batching:

1. If a batch passes and lands, `MQ_HEAD_SHA` becomes the next batch's `MQ_BASE_SHA`, so its `mq/local-blob/<sha>/` directory (`bazel-delta.bdlt`, `verify.json`, `perf.json`, etc.) is already warm on disk.
2. If a batch fails and bisects, sub-batches still share the unchanged `MQ_BASE_LOCAL_BLOB_DIR` (read-only) and never corrupt the base artifacts.
3. If `MQ_BASE_LOCAL_BLOB_DIR` has no prior snapshot (first run or out-of-band push), the verify script cleanly falls back to a full run and seeds `$MQ_HEAD_LOCAL_BLOB_DIR` for subsequent batches; `git-mq` automatically prunes older SHA directories beyond the 50 most recent on each landing.

## Sandboxed execution (optional add-on)

Local execution is the default; opt in via `[executor] kind = "cmd"` to isolate untrusted builds in disposable Firecracker microVMs over `AF_VSOCK` with no network, no host credentials, and a read-only remote build cache proxy. See [Executor Protocol](docs/executor-protocol.md) and [`examples/firecracker-kvm/`](examples/firecracker-kvm/README.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/firecracker-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/firecracker-light.svg">
  <img alt="Single Linux KVM merge-queue host architecture: agents submit PRs into host /repo/.git refs/mq/queue/*; git-mq drain holds SSH and cache keys on the host, restores fresh ~0.58 s copy-on-write Firecracker MicroVMs over host-local vsock with no eth0, no creds, RO cache, and SIGKILL, optionally dispatches compile and test work to a remote build cluster through a read-only vsock cache proxy (0 B PR cache writes), bisects failures into <= 2 KB cards, pushes passing commits to origin/main, and warms snapshots and remote cache post-merge" src="docs/firecracker-light.svg" width="1060">
</picture>

## [wip] GitHub PR integration (optional add-on)

Local CLI/MCP workflows need no external forge; opt in via `mq-gh-bridge` to drive `git-mq` from GitHub's native **Approve** and **Enable auto-merge** buttons via NAT-friendly polling or HMAC-SHA256 webhooks while keeping `git-mq` the sole writer to `main`. See [`examples/github-bridge/`](examples/github-bridge/README.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/github-bridge-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/github-bridge-light.svg">
  <img alt="git-mq GitHub PR integration diagram showing the 3-piece Ruleset contract, Poll and HMAC-SHA256 Webhook triggers into mq-gh-bridge and git-mq drain, --no-ff CAS push to origin/main, native Merged PR closure, and <= 2 KB failure card posting" src="docs/github-bridge-light.svg" width="1060">
</picture>

## Documentation

| Guide | Covers |
|---|---|
| [Agents & Worktrees](docs/agents-and-worktrees.md) | `AGENTS.md` template, MCP (`git mq mcp`), stacked `git mq wt`, warm `pool_size` slots |

### Optional CoW Worktrees (`git-twig`)

Want near-instant, space-saving Copy-on-Write worktrees on APFS / Btrfs / ReFS? Huge shoutout to [`leostera/git-twig`](https://github.com/leostera/git-twig) — `git-mq` supports it as an opt-in worktree backend (defaulting to standard `git worktree add`):

```toml
[worktrees]
backend = "twig" # "git" (default) | "twig" | "auto" (or override via MQ_WORKTREE_BACKEND)
```

When `git-twig` is unavailable or unsupported on a filesystem, `git-mq` falls back cleanly to `git worktree add`.
| [Failures & Stacks](docs/failures-and-stacks.md) | Bisection, `<= 2 KB` failure card JSON, and `StackOwnership` TTL rules |
| [Configuration & Impact Scoping](docs/configuration.md) | `.mq.toml`, `[impact]` build-graph scoping, `[executor]`, hooks, `queue_sync` |
| [Executor Protocol](docs/executor-protocol.md) | JSON v1 `ExecutorRequestV1` / `ExecutorResponseV1` wire spec and trust-tier attestation |
| [Firecracker KVM Sandbox](examples/firecracker-kvm/README.md) | `mq-fc-executor`, guest `/sbin/init` agent, RBE vsock proxy, live KVM harness |
| [GitHub PR Bridge](examples/github-bridge/README.md) | `mq-gh-bridge`, 3-piece Ruleset contract, poll vs webhook modes, `strategy = "merge"` |

## Formal verification

Lean 4 (`formal/lean/MergeQueue.lean`, zero `sorry`) and 9 TLA+ specs (`formal/tla/`) verify bisect, conservation, truncation, leases, stack ownership, and the executor protocol. Run `./formal/verify.sh` to check both.

## License

MIT. See [LICENSE](LICENSE).
