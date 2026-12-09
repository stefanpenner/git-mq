# AGENTS.md — git-mq Workflow & Guardrails

1. **Keep the primary root checkout strictly coordination-only.**
   - Only run inspection and queue-coordination commands (`git mq status`, `git mq wt ...`, `git mq doctor`, `git mq claim`) from the root checkout.
   - `git mq hook install` installs both `pre-commit` (blocks automated agent commits on root `main`) and `pre-push` (blocks direct pushes bypassing `git-mq`).
2. **Work inside leased pooled `git-mq` worktrees (never raw `git worktree add`).**
   - Inspect in-flight work first (`git mq status`, `git mq wt dag`, `git mq failures`), then start in a linked worktree:
     ```sh
     git mq wt new <slug> --owner <agent>
     ```
   - `.mq.toml` enables `pool_size = 4` with `clean_ignored = false`, so `git mq wt new <slug>` creates a task-named symlink `.worktrees/<slug> -> wt-slot-*` and keeps gitignored Cargo build caches warm across tasks.
3. **Run both gate checks before submitting.**
   ```sh
   cargo clippy --all-targets -- -D warnings && cargo clippy --no-default-features --all-targets -- -D warnings
   cargo test && cargo test --no-default-features
   ```
4. **Land via the merge queue (never push directly to `origin/main` or pass `--no-verify`).**
   - Commit cleanly inside the leased worktree and submit with:
     ```sh
     git mq submit --wait
     ```
   - When modifying `git-mq`'s CLI, hooks, or daemon logic, run `cargo install --path .` after landing/testing so the active `git-mq` binary matches the repo.
5. **You own what you submit (stacks hold, failures have owners).**
   - Stay in `git mq submit --wait` (or `git mq watch <id>`): waiters keep a drain running and reap expired owners.
   - Exit `1` with your own card: you own that failure for `owner_ttl_secs`. Fix it (`git mq submit --replaces <id> --wait`) or `git mq cancel <id>` (cascades to anything stacked on it). Working in its worktree or `git mq claim <id>` extends the window.
   - Stacked `--after` someone else's failure: keep waiting; you land automatically once they fix it. `parent ... cancelled/abandoned` means restack and submit fresh, or drop it.
