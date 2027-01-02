[← Back to README](../README.md)

# Configuration

## Config (`.mq.toml`)

`git-mq` reads `.mq.toml` from the target branch ref so candidate branches cannot weaken gates.

```toml
[queue]
target_branch = "auto"
batch_size = 4
adaptive_batch = true
auto_drain = true       # git mq init default; set false when running a separate `git mq drain` daemon
coalesce_secs = 10      # wait briefly when idle so concurrent submits batch together
owner_ttl_secs = 1800   # seconds a submitter owns a quarantined item before blocked waiters may reap it
direct_push = "block"   # enforced by `git mq hook install` ("block", "block_during_drain", "allow")

[worktrees]
dir = ".worktrees"
pool_size = 4           # reuse wt-slot-1..4 with <dir>/<slug> task symlinks (0 = off)
require_locks = false   # true requires at least one nonempty --lock scope
allow_overflow = true   # false restricts new leases to available slots when pool_size > 0
slot_prefix = "wt-slot-"
clean_ignored = false   # keep ignored build directories warm across slot reuse
default_ttl_secs = 1800
protect = []            # worktree names/paths excluded from `wt adopt --scan`

[[gates]]
name = "test"
run = "cargo test"
paths = ["src/**", "tests/**", "Cargo.toml"]
retry_exit_codes = [34, 36, 75]   # retry transient infrastructure exit codes instead of bisecting
retry_patterns = ["Operation timed out", "UNAVAILABLE"]   # retry matching transient log lines
max_retries = 2
require_distinct_family = false
```

## Worktree admission

With a strict pool, `git mq wt new` rejects `--path` and fails when no safe slot remains.
In a strict pool, `git mq wt adopt` accepts only configured slots.
The scan skips unlanded or dirty worktrees outside the pool.
When `git mq fix` creates a repair worktree, it reserves the lock `fix:<item_id>`.
The brake controls new leases across linked worktrees. Existing leases and queue draining continue.

- Use `git mq brake set red --reason "Build failures"` to block feature work.
- Check the level and reason with `git mq brake status --json`.
- Use `git mq wt new fix-build --kind repair --lock build` for repairs.
- Use `git mq brake set green` to resume feature work and clear the reason.

Green and amber admit both kinds. Red and incident admit only repairs.
The brake defaults to green. The work kind defaults to feature.
Lock and pool limits apply to both kinds.

## Cross-model review

Submit with `git mq submit --author-family openai --author-model my-model`.
Both flags are optional. Supported author families are `anthropic`, `openai`, and `google`.
The queue batches matching family and model values together.
Gate commands receive `MQ_AUTHOR_FAMILY` and `MQ_AUTHOR_MODEL` when the submitter supplies them.

Set `require_distinct_family = true` on a JSON review gate.
The gate rejects a missing author family before it runs the command.
The command must report a different reviewer family in `$MQ_SUMMARY_JSON`.
For example, an Anthropic reviewer can write `{"reviewer_family":"anthropic"}`.
The gate fails on a missing, blank, malformed, or matching family even when the command succeeds.
The check relies on the submitter and gate to report their families accurately.

A replacement inherits each author field unless you supply a new value.
With `queue_sync = "remote"`, the queue ref carries an annotated Git tag when either author field exists.
Use `git rev-parse '<queue-ref>^{commit}'` to read the submitted commit.
Update all drainers before enabling the review gate.

## Build-graph scoping (`[impact]`)

`[impact]` works across every deployment scale (laptop, build cluster, or Firecracker production) to test only affected targets per commit and bisect on failed target labels:

```toml
[impact]
driver = "bazel"                           # built-in Bazel driver, OR `cmd = "..."` (stdin/stdout JSON v1)
universe = ["//...", "//rbe:verify_matrix"]

[[gates]]
name = "verify"
run = 'bazel test --config=rbe-verify --build_event_json_file="$MQ_SUMMARY_JSON" --target_pattern_file="$MQ_VERIFY_TARGETS_FILE"'
scope = "impact"                           # writes target list to MQ_VERIFY_TARGETS_FILE and sets MQ_VERIFY_MODE
summary_format = "bazel_bep"               # reads failed_targets/passed_targets from Bazel BEP JSON
```

- The built-in `bazel` driver reads Bazel tags (`mq-barrier`, `mq-always-verify`, `mq-ignore-affected`) and falls back to `MQ_VERIFY_MODE=full` on build/config edits (`BUILD`, `BUILD.bazel`, `*.bzl`, `MODULE.bazel`, `.bazelrc`), barrier hits, or analyzer errors.
- Narrow commits (`<= fast_lane_max_targets`, default `16`) jump ahead in a fast lane, overlapping targets batch together, barriers run isolated, and `max_defer_secs` (default `300`) prevents starvation (set `schedule = "fifo"` for strict FIFO).
- Custom build tools can configure `cmd` instead (reads `{schema_version, base_sha, changes}` on stdin, writes `{schema_version, results}` on stdout).

## Sandboxed execution (`[executor]`)

By default gates run in the local worktree (`[executor] kind = "local"`). Setting `kind = "cmd"` delegates verification to any external sandbox over stdin/stdout JSON v1 (`ExecutorRequestV1` -> `ExecutorResponseV1`):

```toml
[executor]
kind = "cmd"
cmd = "mq-fc-executor --config firecracker.toml"
```

See [Executor Protocol](executor-protocol.md) for the complete JSON v1 wire schema and [`examples/firecracker-kvm/`](../examples/firecracker-kvm/README.md) for the Firecracker KVM microVM runner.

## Hooks, direct-push guards & Git refs

- `git mq hook install` blocks direct pushes to `main` across worktrees while allowing `drain`, feature branches, and `refs/mq/*` (`GIT_MQ_ALLOW_DIRECT_PUSH=1` or `GIT_MQ_FORCE_DIRECT_PUSH=1` overrides).
- `queue_sync = "remote"` (experimental, default `"local"`) syncs queue/failure/claim refs through `origin` (~300–800 ms submit latency; cards stay local). See [PR #1](https://github.com/stefanpenner/git-mq/pull/1).
- Queue state lives in Git refs (`refs/mq/{queue,failed,claimed}/*`, `refs/mq/base/*`, `refs/mq/archived/*`); logs and metrics live under `.git/mq/`.
