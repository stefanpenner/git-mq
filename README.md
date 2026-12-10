# git-mq

[![CI](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml/badge.svg)](https://github.com/stefanpenner/git-mq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Thousands of PRs/hr from one Git-native merge queue** — `~37–106 ms` queue overhead (`~3,650 / hr` on 15 s incremental tests, `~20,000+ / hr` on warm caches), scaling from laptop multi-agent to Firecracker + GitHub PRs.

Same scheduler, build-graph scoping, fast-lane ordering, bisect, Git refs, and Lean 4 + TLA+ core at every scale:
- **On your laptop:** Run parallel coding agents in reused worktrees, submit commits with `git mq submit --wait` (or MCP), and return small (`<= 2 KB`) failure cards when a check fails.
- **With a build cluster:** Scale compile and test compute horizontally across remote workers while sharing one build cache.
- **In production on GitHub:** Verify untrusted pull requests inside disposable Firecracker microVMs, and land them through GitHub's native **Approve** and **Enable auto-merge** buttons via polling or webhooks.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/flow-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/flow-light.svg">
  <img alt="git-mq workflow: side-by-side command comparison from standard Git (checkout -b, commit, push PR, pull --rebase) to git-mq (wt new + cd, unchanged commit, submit --wait, sync) above a single-host pipeline with agent worktrees, git-mq drain, warm worktree, optional remote build cluster and cache, origin/main atomic push, and <= 2 KB failure cards" src="docs/flow-light.svg" width="1060">
</picture>

| Scale | Submitters | Gate Execution | Added Pieces |
|---|---|---|---|
| **On your laptop** | Parallel agents / devs (`CLI` / `MCP`) | Local warm worktree (`[impact]` optional) | `git mq init` |
| **With a build cluster** | Local + LAN agents | Horizontal remote build/test workers + shared cache | Remote build/cache config (e.g. Bazel RBE) |
| **In production on GitHub** | Local agents **+** GitHub PRs (including forks) | Disposable Firecracker microVMs + read-only cache proxy | `mq-fc-executor` + `mq-gh-bridge` (poll or webhooks) |

Queue overhead is **~37–106 ms per commit** across `4–64` branch batches ([benchmark](examples/bench.rs)), so gate speed sets throughput:

| Gate profile | Typical gate time | `git-mq` (`16`-branch batch) | Serialized 1-by-1 |
|---|---:|---:|---:|
| **Warm RBE cache hit** | `2–3 s` | **~20,000+ / hr** | `1,200–1,800 / hr` |
| **Incremental test** | `15 s` | **~3,650 / hr** | `240 / hr` |
| **1–2 min build** | `60–120 s` | **~475–950 / hr** | `30–60 / hr` |
| **Multi-OS + formal matrix** | `4.1 min` (`9.9 min` p99) | **~230 / hr** (`~60/hr` at batch=4) | `~14 / hr` |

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

## Sandboxed execution

Isolate untrusted builds in disposable Firecracker microVMs over `AF_VSOCK` with no network, no host credentials, and a read-only remote build cache proxy (`[executor] kind = "cmd"`). See [Executor Protocol](docs/executor-protocol.md) and [`examples/firecracker-kvm/`](examples/firecracker-kvm/README.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/firecracker-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/firecracker-light.svg">
  <img alt="Single Linux KVM merge-queue host architecture: agents submit PRs into host /repo/.git refs/mq/queue/*; git-mq drain holds SSH and cache keys on the host, restores fresh ~0.58 s copy-on-write Firecracker MicroVMs over host-local vsock with no eth0, no creds, RO cache, and SIGKILL, optionally dispatches compile and test work to a remote build cluster through a read-only vsock cache proxy (0 B PR cache writes), bisects failures into <= 2 KB cards, pushes passing commits to origin/main, and warms snapshots and remote cache post-merge" src="docs/firecracker-light.svg" width="1060">
</picture>

## GitHub PR integration

Drive `git-mq` from GitHub's native **Approve** and **Enable auto-merge** buttons via NAT-friendly polling or HMAC-SHA256 webhooks while keeping `git-mq` the sole writer to `main`. See [`examples/github-bridge/`](examples/github-bridge/README.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/github-bridge-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/github-bridge-light.svg">
  <img alt="git-mq GitHub PR integration diagram showing the 3-piece Ruleset contract, Poll and HMAC-SHA256 Webhook triggers into mq-gh-bridge and git-mq drain, --no-ff CAS push to origin/main, native Merged PR closure, and <= 2 KB failure card posting" src="docs/github-bridge-light.svg" width="1060">
</picture>

## Documentation

| Guide | Covers |
|---|---|
| [Agents & Worktrees](docs/agents-and-worktrees.md) | `AGENTS.md` template, MCP (`git mq mcp`), stacked `git mq wt`, warm `pool_size` slots |
| [Failures & Stacks](docs/failures-and-stacks.md) | Bisection, `<= 2 KB` failure card JSON, and `StackOwnership` TTL rules |
| [Configuration & Impact Scoping](docs/configuration.md) | `.mq.toml`, `[impact]` build-graph scoping, `[executor]`, hooks, `queue_sync` |
| [Executor Protocol](docs/executor-protocol.md) | JSON v1 `ExecutorRequestV1` / `ExecutorResponseV1` wire spec and trust-tier attestation |
| [Firecracker KVM Sandbox](examples/firecracker-kvm/README.md) | `mq-fc-executor`, guest `/sbin/init` agent, RBE vsock proxy, live KVM harness |
| [GitHub PR Bridge](examples/github-bridge/README.md) | `mq-gh-bridge`, 3-piece Ruleset contract, poll vs webhook modes, `strategy = "merge"` |

## Formal verification

Lean 4 (`formal/lean/MergeQueue.lean`, zero `sorry`) and 9 TLA+ specs (`formal/tla/`) verify bisect, conservation, truncation, leases, stack ownership, and the executor protocol. Run `./formal/verify.sh` to check both.

## License

MIT. See [LICENSE](LICENSE).
