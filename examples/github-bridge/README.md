# GitHub PR Bridge Example (`git-mq-github`)

Bridges GitHub Pull Requests onto `git-mq`'s single-writer merge queue using native **Approve** + **Enable auto-merge** controls, supporting both **Poll** (behind NAT, zero webhooks) and **Webhook** (`POST /webhook`, HMAC-SHA256) modes over one pure `reconcile_once()` core.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../docs/github-bridge-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="../../docs/github-bridge-light.svg">
  <img alt="git-mq GitHub PR integration diagram showing the 3-piece Ruleset contract, Poll and HMAC-SHA256 Webhook triggers into mq-gh-bridge and git-mq drain, --no-ff CAS push to origin/main, native Merged PR closure, and <= 2 KB failure card posting" src="../../docs/github-bridge-light.svg" width="1060">
</picture>

## How It Works

1. **Three-piece GitHub Ruleset on `main`:**
   - Enable **Allow auto-merge** on the repository.
   - Require pull request approvals and require status check `git-mq`.
   - Restrict direct pushes to `main` (grant Ruleset bypass only to `git-mq[bot]` / the queue host).
2. **Never green while open:** `mq-gh-bridge` holds the `git-mq` check at `queued` or `in_progress` for every open PR, so stale approvals can never bypass the queue or race GitHub's native auto-merger.
3. **Native trigger + cancel:** When a PR is approved and a Write+ maintainer clicks **Enable auto-merge**, the bridge fetches `refs/pull/<N>/head` (verifying the exact `headRefOid`) and enqueues it in `git-mq` (with `--after` for stacked PRs and `--replaces` on force-push). Disabling auto-merge or closing the PR cancels a `Queued` item.
4. **Land natively with `strategy = "merge"`:** `git-mq` creates a `--no-ff` merge commit on `origin/main` whose second parent is the PR's exact `headRefOid`. GitHub flips the PR to **Merged** automatically (for both same-repo and fork PRs), then the bridge retargets stacked child PRs to `main` and posts `success`.
5. **Fail closed on quarantine:** If verification fails, `mq-gh-bridge` marks the check `failure`, posts a sticky `<= 2 KB` failure card comment, and calls `disablePullRequestAutoMerge`.

## Layout

| Path | Purpose |
|---|---|
| [`src/config.rs`](src/config.rs) | `BridgeConfig` TOML parser/validator (poll, webhook, fork/enabler policy, GitHub App) |
| [`src/model.rs`](src/model.rs) | PR, permission, check-run, and atomic `BridgeState` types |
| [`src/reconcile.rs`](src/reconcile.rs) | Pure `decide_actions()` state machine shared by `once`, `poll`, and `webhook` |
| [`src/github.rs`](src/github.rs) | `GitHubClient` trait + `GhCliClient` (`gh api` + RS256 GitHub App token minting) |
| [`src/bridge.rs`](src/bridge.rs) | `Bridge::reconcile_once()`, verified `refs/pull/<N>/head` fetch, `run_poll_loop` |
| [`src/webhook.rs`](src/webhook.rs) | RFC 2104 HMAC-SHA256 verification + `TcpListener` webhook server + fallback poll |
| [`src/bin/mq_gh_bridge.rs`](src/bin/mq_gh_bridge.rs) | `mq-gh-bridge` CLI (`once`, `poll`, `webhook`) |
| [`github-bridge.example.toml`](github-bridge.example.toml) | Annotated sample config for both modes |

## Usage

1. Set `strategy = "merge"` in `.mq.toml` so landed commits include each PR head SHA cleanly:

```toml
[queue]
strategy = "merge"
```

2. Copy [`github-bridge.example.toml`](github-bridge.example.toml) to `github-bridge.toml`, then run either mode on the merge-queue host alongside `git mq drain`:

```sh
# One reconciliation pass (JSON report)
cargo run -p git-mq-github -- once --config github-bridge.toml

# Poll every 5s (works behind NAT, zero inbound ports)
cargo run -p git-mq-github -- poll --config github-bridge.toml

# Instant webhook trigger + HMAC-SHA256 verification + 60s fallback poll
GITHUB_WEBHOOK_SECRET="..." cargo run -p git-mq-github -- webhook --config github-bridge.toml
```

3. Run the unit and end-to-end integration tests:

```sh
cargo test -p git-mq-github
```
