[← Back to README](../README.md)

# Failures & Stacks

## When a batch fails

1. `git-mq` bisects the batch, lands passing commits onto `main`, and isolates the failing commit. When `[impact]` and `failed_targets` (or `summary_format = "bazel_bep"`) point to one independent suspect, `git-mq` quarantines it right away and runs one verify pass over the remaining items.
2. Failed items move to `refs/mq/failed/<id>` with a `<= 2 KB` JSON error card:

```json
{
  "item_id": "api-fix-3d94fe35",
  "reason": "gate_failed",
  "gate": "verify",
  "summary": "gate 'verify' failed with exit code 3",
  "tail": "//site:smoke_test FAILED in 1.6s\nFAIL: bundle exceeds 6 MiB cap",
  "retry_command": "git checkout -B api-fix 3d94fe35 && git rebase c20428a8 && git mq submit",
  "session": "conversation://7d972308-..."
}
```

3. The submitter owns the failure during `owner_ttl_secs` (`1800`s by default; see [Stacks & ownership](#stacks--ownership)). `git mq submit --wait` exits `1` with the card, `[hooks] on_fail` can invoke a fixer (`git mq fix <id>`), and `git mq claim --next` picks up only abandoned or expired items.

## Stacks & ownership

Each quarantined item keeps a single owner until fixed, cancelled, or reaped. Model-checked in [`formal/tla/StackOwnership.tla`](../formal/tla/StackOwnership.tla).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="stacks-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="stacks-light.svg">
  <img alt="git-mq submitter-accountable stacks: a failed item is quarantined and owned by its submitter, who fixes it with submit --replaces or cancels it; if the owner window lapses a waiter reaps it and its stacked descendants are cancelled. Children stacked --after a quarantined parent stay queued and land automatically once it is fixed." src="stacks-light.svg" width="1060">
</picture>

- Run `git mq submit --replaces <id>` to requeue a fix, or `git mq cancel <id>` to drop it. Editing the worktree or running `git mq claim <id>` renews the TTL (`owner_ttl_secs`), which can be transferred explicitly but never revived once expired.
- Items submitted `--after` a quarantined parent wait under `blocked` in `git mq status`, retarget automatically when `--replaces` arrives, and let unrelated siblings keep landing during bisects.
- If `owner_ttl_secs` expires while a stacked child is waiting, the waiter marks the parent `abandoned` and cancels unlanded descendants so blocked submitters unblock. Failures with no waiters stay quarantined.
- `submit --wait` and `watch` drive draining and expiry checks automatically without a background daemon.
