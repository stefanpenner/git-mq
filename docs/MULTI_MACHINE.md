# Multi-Machine `git-mq` Design (Setups 3 & 4)

This document captures the mental model, Git ref layout, scaling math, and implementation checklist for running `git-mq` across **multiple machines** (collaborators, cloud agent devboxes, dedicated warm runner boxes, and failover runners) using pure Git refs with zero extra servers.

---

## Status Today vs. Target

| Setup | Description | Status |
|---|---|---|
| **1. Local-only** | Offline or `--local-only`; lands onto local `main`. | Implemented |
| **2. Single machine + `origin`** | Default (`queue_sync = "local"`): `refs/mq/*` stay local (`~15 ms`), `drain` fetches & pushes verified `main` to `origin`. | Implemented |
| **3. Multi-machine collaborators** | Laptops, cloud devboxes, and teammates submit, claim failures, and inspect `<= 2 KB` cards through `origin`. | Partial (`queue/*` & `claimed/*` work under `queue_sync = "remote"`; needs `meta/*`, `card/*`, scoped remote fetch) |
| **4. Multi-machine runners** | One dedicated warm runner box or N failover runners draining the same repo. | Partial (`main` safety via `--force-with-lease` works; needs `runner/lease` CAS + heartbeat) |

---

## Mental Model: `origin` as a Shared Whiteboard

Machines never talk to each other directly. There is no RPC server, database, or shared filesystem. Every actor simply **reads sticky-notes from `origin` (`git fetch`)** and **atomically swaps sticky-notes on `origin` (`git push --atomic --force-with-lease`)**.

```text
origin (GitHub, GitLab, Forgejo, or bare SSH repo)
├── refs/heads/main            <- target branch (atomic --force-with-lease push)
├── refs/mq/queue/<id>         <- candidate commit SHA (deleted on land/quarantine)
├── refs/mq/meta/<id>          <- orphan commit JSON: { priority, after, submitted_by, session, submitted_at }
├── refs/mq/failed/<id>        <- quarantined commit SHA
├── refs/mq/card/<id>          <- orphan commit JSON: <=2 KB FailureReport
├── refs/mq/claimed/<id>       <- atomic CAS lease commit: { owner, claimed_at, expires_at }
└── refs/mq/runner/lease       <- optional atomic CAS runner lease: { runner_id, host, expires_at }
```

**What stays local-only (never pushed to Git):**
- The warm runner worktree and incremental build caches (Cargo, Bazel Skyframe, Turborepo).
- Multi-MB raw build/test logs (`logs/`). If using a build farm with Build Event Service (e.g. BuildBuddy), put the URL in `log_path`.
- `state.json` becomes a fast local materialized view rebuilt from `refs/mq/*`.

---

## The 4 Actors

1. **Worker Agent (any machine):** Commits in its local worktree, runs `git mq submit`, and moves on. Atomically pushes `refs/mq/queue/<id>` + `refs/mq/meta/<id>`. Never touches `main` or waits on a build.
2. **Runner (one warm box, or standby failover boxes):** Fetches `refs/mq/queue/*`, `refs/mq/meta/*`, and `origin/main`. Applies the batch onto its warm worktree, verifies once (locally or on a build farm), and either:
   - **Green:** atomically advances `main` (`--force-with-lease=<old-main>`) and deletes landed `queue/<id>` + `meta/<id>` refs in one `git push --atomic`.
   - **Red:** bisects locally, lands passing commits, and moves the culprit to `failed/<id>` + `card/<id>` while deleting `queue/<id>`.
3. **Fixer Agent (any machine, or original session woken by `on_fail`):** Fetches `failed/*`, `card/*`, `claimed/*`. Races to create `claimed/<id>` with `--force-with-lease=refs/mq/claimed/<id>:` (empty = must not exist). Git accepts exactly 1 fixer across all machines. The winner checks out `failed/<id>`, reads `card/<id>` (including `submitted_by` and `session`), fixes the issue, and submits with `--replaces <id>` (atomically deleting `failed/<id>`, `card/<id>`, `claimed/<id>`).
4. **Human (any machine):** Runs `git mq status` or `git mq ui` read-only without disturbing active builds.

---

## Failure Modes & Safety Guarantees

- **External push to `main` mid-build:** Runner's `--force-with-lease` on `main` fails cleanly (`StaleLease`). Runner fetches new `main`, rebases the batch, re-verifies, and pushes. `main` is never clobbered.
- **Two machines run `git mq drain` simultaneously:** With `refs/mq/runner/lease` (60 s TTL heartbeat, identical protocol to `formal/tla/ClaimLease.tla`), only one runner tests at a time; if that box loses power, a standby runner steals the expired lease cleanly. Even without a runner lease, `--force-with-lease` on `main` prevents corruption.
- **Fixer claims a failure, then crashes or sleeps:** `claimed/<id>` expires after `ttl_secs`; another fixer atomically swaps `claimed/<id>` using `--force-with-lease=refs/mq/claimed/<id>:<expired-sha>`.

---

## Practical Throughput & Scaling Limits

$$\text{max landings/hr} \approx \frac{B \times 3600}{T_{\text{verify}}(B)}$$

- **Throughput ceiling** is set by warm verify time `T_verify` and batch size `B` (not Git push latency of `~0.5 s`): e.g. `T_verify = 30 s, B = 4–8` lands **~480–900 commits/hr**; `T_verify = 90 s, B = 8` on RBE lands **~320 commits/hr**.
- **On `github.com`:** Comfortable up to **~5–20 machines / ~50–150 agents / ~200–300 commits/hr**. Keep remote `watch` polling `>= 5–10 s` with jitter to stay well below GitHub secondary rate limits.
- **Higher scale (100–1,000+ agents):** Point `queue_remote = "mq"` at a lightweight bare SSH Git repo or Forgejo instance on the same LAN as your build farm (`~30 ms` pushes, 5–10 pushes/sec), and push only verified `main` to GitHub.
- **Ref hygiene:** Landed/discarded items delete all their refs atomically, keeping total advertised refs at `~2 * queue_depth + 3 * open_failures`. Add `git mq gc --older-than 7d` to expire abandoned failures.

---

## Implementation Checklist (To Resume Setups 3 & 4)

1. **`refs/mq/meta/<id>`:** On `submit_item` (when `queue_sync = "remote"`), create a tiny orphan commit (`create_lease_commit` helper) with `{ priority, after, submitted_by, session, submitted_at }` and push `queue/<id>` + `meta/<id>` in a single `git push --atomic`. Rehydrate metadata in `reconcile_queue_refs`, and delete `meta/<id>` on land/cancel.
2. **`refs/mq/card/<id>`:** On `quarantine_item` (when `queue_sync = "remote"`), push the `<= 2 KB` JSON `FailureReport` as an orphan commit at `refs/mq/card/<id>` alongside `refs/mq/failed/<id>`. Have `load_failures` / `claim_failure` read remote `card/*` refs when `queue_sync = "remote"`.
3. **Scoped remote fetch in `status`, `watch`, `failures`:** When `queue_sync = "remote"`, run a lightweight scoped `git fetch` of `refs/mq/*` and `refs/heads/<target>` (with jittered poll interval in `watch`).
4. **Optional `queue_remote`:** Allow `[queue] queue_remote = "mq"` distinct from `remote = "origin"` so high-volume fleets can keep `refs/mq/*` on a LAN Git mirror while landing `main` to GitHub.
5. **Remote runner lease (`refs/mq/runner/lease`):** Reuse `cas_update_ref` + background heartbeat thread renewing every `ttl / 3` seconds during `drain_once`; exit cleanly if another runner holds an unexpired lease.
6. **Formal verification & TDD:**
   - Extend `formal/tla/ClaimLease.tla` (or add `RunnerLease.tla`) for runner lease heartbeat + crash takeover.
   - Add a 2-clone integration test (`t17_multi_machine_submit_drain_claim_replace_across_clones`) with two completely separate local clones sharing one bare `origin.git` (zero shared filesystem!).
7. **`state.json` compaction:** Retain the latest ~200 terminal items in `state.json` while keeping `events.jsonl` append-only.
