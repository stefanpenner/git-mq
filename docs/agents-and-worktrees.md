[← Back to README](../README.md)

# Agents & Worktrees

## Agent setup (`AGENTS.md` or MCP)

All commands print compact JSON when stdout is not a TTY. Set `MQ_OWNER` and `MQ_SESSION` so failure cards link back to the active session:

```text
1. Before editing, check `git mq status`, `git mq wt dag`, and `git mq failures` to see active work, avoid file collisions, or stack with `--from` / `--after`.
2. Keep the primary root checkout for coordination only (`status`, `wt`, `claim`). Create a leased worktree (`git mq wt new <slug> [--from <parent>] [--after <dep>] --owner <agent>`) for all edits, builds, tests, and commits.
3. Submit with `git mq submit --wait` (add `--drain` if `auto_drain = false`). For stacked submits, run `git mq submit` then `git mq watch <id>`.
4. On exit `0`, your commit landed. On exit `1`, read the `<= 2 KB` failure card. If it is your failure, fix it in the warm worktree and run `git mq submit --replaces <id> --wait`, or withdraw it with `git mq cancel <id>`.
5. If stacked `--after` someone else's failure, keep waiting: your item stays queued and verifies once they replace it, or fails with `parent ... abandoned` if their `owner_ttl_secs` window expires.
6. Run `git mq sync` to stay rebased on `main`.
```

For MCP clients (Codex, Claude Code, VS Code), `git mq mcp` exposes `mq_submit`, `mq_status`, `mq_impact`, `mq_stats`, `mq_claim`, and `mq_wt_*`.

## Watching a group

Use a unique group or session for each run. Create all its leases before starting the watch. A completed snapshot cannot account for workers that enroll later.

```sh
git mq wt new auth --group run-42 --session build-42
git mq wt new api --group run-42 --after auth
git mq wt meta auth --pid "$worker_pid"
git mq watch --group run-42 --timeout-secs 1800 --json
```

Attach the actual worker PID while its lease is active. You can also set the group once with `wt meta --group`, or use `submit --group` for an unmanaged branch. The old `--card` flag still works. JSON includes both names for the same value. The external `task_id` stays independent.

Repeated `--group` flags and `--session` select a union. A session matches the original session through handoffs. A selector watch leaves automatic fixers enabled and follows replacements and upstream blockers. It waits through a bounded dispatch reservation or an explicit claim. A submitter’s ownership window alone does not delay failure.

Exit 0 means drained. Exit 1 signals actionable failure, including cancellation or a dead unsubmitted worker. Exit 2 means unknown selection, timeout or error. Failure receipts survive pruning, so use a new run ID when starting over. To watch and take responsibility for a single item, use `git mq watch <id>` alone.

## Stacked worktrees (optional)

`git mq worktree` (`git mq wt`) is optional; if you manage Git worktrees yourself, you can ignore it.

```sh
git mq wt new api --from auth                 # branch off auth and add `--after auth`
git mq wt dag                                # show worktree slots, dependencies, and queue state
git mq wt rm auth --archive                  # snapshot dirty work to refs/mq/archived/<name>, then remove/park
```

- `git mq sync` uses `git rebase --onto` from stored cut-points (`refs/mq/base/*`) even after amending or resetting a parent branch. Repeating `--from` creates an octopus merge-base (`--from auth --from db`).
- Clean worktrees are deleted (or returned to a pool slot) after landing and run `[hooks] on_prune`. Expired empty leases are removed; expired dirty worktrees become claimable error cards in `git mq claim --next`.
- Use `git mq wt renew` for long tasks and `git mq wt adopt --scan` to clean up stale worktrees.

### Warm worktree pool (`pool_size`)

Build tools that key caches by workspace path (Bazel, Cargo `target/`, Buck2, CMake, Node) cold-start in fresh directories. Setting `pool_size` under `[worktrees]` reuses `<dir>/wt-slot-1` .. `wt-slot-N` across tasks:

- `git mq wt new feat-auth` creates a symlink `<dir>/feat-auth -> wt-slot-1` (Unix) and shows `slot=wt-slot-1` in `wt new`, `wt dag`, and `git mq ui`.
- When a slotted worktree lands, is removed cleanly, or expires empty, `git-mq` deletes the symlink, cleans untracked files (`git clean -fd`), and skips `[hooks] on_prune`. Ignored build caches (`target/`, `node_modules/`, `build/`) stay warm unless `clean_ignored = true`.
- Unlanded or dirty (`Claimable`) slots stay pinned until resolved; when every slot is busy, `wt new` falls back to `<dir>/<slug>`.
