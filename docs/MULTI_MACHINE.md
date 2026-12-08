# RFC: Multi-Machine `git-mq` (Collaborators & Remote Runners)

This document synthesizes the design, mental model, operational trade-offs, and scaling math for running `git-mq` across **multiple machines** — without introducing a server, database, or custom RPC protocol.

---

## 1. Why Local Is the Default, and When Remote Earns Its Keep

`git-mq` separates two orthogonal concerns:
1. **Target sync (`origin/main`):** Fetching `origin/main` and atomically pushing verified commits to `origin/main` with `--force-with-lease`. Almost every repo with a remote wants this.
2. **Queue ref sync (`refs/mq/*`):** Pushing and fetching ephemeral queue, metadata, failure-card, and lease refs.

For a **single machine** running agents locally and pushing verified `main` to GitHub, pushing `refs/mq/*` to GitHub adds `300–800 ms` of SSH latency on every `submit` and `claim`, consumes GitHub rate limits, and breaks offline submits for almost zero benefit. That is why **`queue_sync = "local"` is the default** (`~15 ms` local ref operations, zero GitHub ref noise, verified `main` still pushed atomically).

**`queue_sync = "remote"` earns its keep in 4 concrete setups:**
1. **Offloading builds off your laptop (laptop + dedicated warm runner box):** Agents on your laptop submit and stay cool/quiet while a Mac Studio, Linux workstation, or cloud box sitting next to your RBE cluster drains 24/7 on a permanently warm build cache.
2. **Agents across multiple cloud VMs or containers:** Remote devboxes do not share a `.git` directory; `origin` is the only shared medium, letting all of them feed one queue and one warm runner.
3. **Small teams (2–10 engineers) each running agents:** Without a shared queue, Engineer A's local runner and Engineer B's local runner collide on `origin/main` (`--force-with-lease` retries and duplicate builds). A shared queue batches cross-engineer commits together and catches semantic conflicts before `main`.
4. **Laptop-lid-closed / overnight failover:** Queue work before walking away; an always-on box finishes draining, quarantines any bad commit with its `<= 2 KB` failure card, and an overnight fixer on another machine can claim and repair it.

### All Four Topologies from One Architecture

| Setup | How it works | Status today |
|---|---|---|
| **1. Local-only** *(offline / `--local-only`)* | Local `refs/mq/*` + `DrainLock`/`StateLock`. `~15 ms` submits, lands onto local `main`. | Implemented |
| **2. Single machine + `origin`** *(default `queue_sync = "local"`)* | Local `refs/mq/*`; `drain` fetches `origin/main` and pushes verified `main` atomically to `origin`. | Implemented |
| **3. Multi-machine collaborators** | Any machine submits (`queue/*` + `meta/*`), claims failures (`claimed/*`), reads `<= 2 KB` cards (`card/*`), and syncs `origin/main`. | Partial (`queue/*` + `claimed/*` work; needs `meta/*`, `card/*`, scoped fetch) |
| **4. Multi-machine runners** | One dedicated warm runner box or N failover runners coordinating via an atomic CAS `runner/lease` + heartbeat. | Partial (`main` safety works; needs `runner/lease` + heartbeat) |

---

## 2. Mental Model: `origin` as a Shared Whiteboard

Think of **`origin` (GitHub, GitLab, Forgejo, or any bare SSH Git repo)** as a **shared whiteboard with atomic sticky-notes (Git refs)**.

Machines never talk to each other directly. There is no server, no RPC, and no shared filesystem. Every actor simply **reads sticky-notes (`git fetch`)** and **atomically swaps sticky-notes (`git push --atomic --force-with-lease`)**. Git itself is the queue, the mailbox, and the lock manager.

### Shared Git Ref Layout vs. Local-Only State

```text
origin (shared coordination plane — tiny, ephemeral, deleted on resolution)
├── refs/heads/main            <- target branch (atomic --force-with-lease push)
├── refs/mq/queue/<id>         <- candidate commit SHA
├── refs/mq/meta/<id>          <- orphan commit JSON: { priority, after, submitted_by, session, submitted_at }
├── refs/mq/failed/<id>        <- quarantined commit SHA
├── refs/mq/card/<id>          <- orphan commit JSON: <= 2 KB FailureReport
├── refs/mq/claimed/<id>       <- atomic CAS lease commit: { owner, claimed_at, expires_at }
└── refs/mq/runner/lease       <- optional atomic CAS runner lease: { runner_id, host, expires_at }
```

**What stays local-only (never pushed to Git):**
- **Warm runner worktree & build caches** (Cargo `target/`, Bazel Skyframe, Turborepo) — stay hot on the runner box.
- **Multi-MB raw build/test logs** (`logs/`) — stay local to the runner (if using a build farm with Build Event Service like BuildBuddy, `log_path` can store the BES URL).
- **`state.json`** — becomes a fast local materialized view rebuilt from `refs/mq/*` rather than cross-machine ground truth.

> **Important implementation lesson from live dogfooding:** All internal metadata/lease orphan commits (`meta/*`, `card/*`, `claimed/*`, `runner/lease`) MUST be created with `-c commit.gpgsign=false` so SSH/GPG/TouchID signing agents never prompt or contend under parallel agent bursts.

---

## 3. The 4 Actors & Concrete 60-Second Walkthrough

### The 4 Actors

1. **Worker Agent (any machine):** Commits in its local worktree, runs `git mq submit`, and moves on. Atomically pushes `queue/<id>` + `meta/<id>`. Never touches `main` or waits on a build.
2. **Runner (one warm box, or standby failover boxes):** Reads `queue/*`, `meta/*`, and `origin/main`. Applies a batch onto its local warm worktree, verifies once (locally or on a build farm), and pushes the result atomically:
   - **Green:** advances `main` (`--force-with-lease=<old-main>`) and deletes landed `queue/<id>` + `meta/<id>` in one atomic push.
   - **Red:** bisects locally, lands every passing branch, and swaps the single culprit to `failed/<id>` + `card/<id>` while deleting `queue/<id>`.
3. **Fixer Agent (any machine, or the original session woken by `on_fail`):** Reads `failed/*`, `card/*`, and `claimed/*`. Races to create `claimed/<id>` using `--force-with-lease=refs/mq/claimed/<id>:` (*"succeed ONLY if absent"*). Across any number of machines, Git accepts **exactly 1** fixer and rejects the rest.
4. **Human (any machine):** Runs `git mq status` or `git mq ui` read-only without disturbing builds.

### Concrete 60-Second Walkthrough (3 Machines, 1 Broken Commit)

- **t = 0s — Laptop A (Worker 1):** Finishes `fix-auth`, runs `git mq submit`. Pushes `queue/fix-auth-a1b2` + `meta/fix-auth-a1b2` (`priority`, `owner`, `session`). Immediately starts next task.
- **t = 2s — Devbox B (Worker 2):** Finishes `add-cache`, runs `git mq submit`. Pushes `queue/add-cache-c3d4` + `meta/add-cache-c3d4`. Immediately starts next task.
- **t = 5s — Warm Runner C:** Polls `origin`, sees both queued refs, applies both onto its warm worktree, runs checks once (locally or on RBE).
- **t = 25s — Batch fails!** Runner C bisects locally: `fix-auth` passes, `add-cache` fails.
  - Runner C atomically pushes `fix-auth` onto `origin/main` and deletes `queue/fix-auth-a1b2` + `meta/fix-auth-a1b2`.
  - Runner C pushes `failed/add-cache-c3d4` + `card/add-cache-c3d4` (`<= 2 KB` JSON + Worker 2's `session` ID) and deletes `queue/add-cache-c3d4`.
- **t = 28s — Fixers on Laptop A & Devbox B both see the failure:**
  - Both run `git mq claim --next`. Git's atomic CAS lets **only** Laptop A create `claimed/add-cache-c3d4`; Devbox B gets exit 1 and moves on.
  - Laptop A checks out `failed/add-cache-c3d4`, reads `card/add-cache-c3d4`, fixes the bug, and runs `git mq submit --replaces add-cache-c3d4` (atomically posting the replacement and clearing `failed/*`, `card/*`, `claimed/*`).
- **t = 45s — Warm Runner C:** Verifies the replacement and pushes `origin/main`.
- **t = 50s — Any worker on any machine:** Runs `git mq status` / `git mq sync`, fetches `origin/main`, and rebases onto both landed commits.

---

## 4. Failure Handoff: Fresh Fixer vs. Resuming Original Session

Because `meta/<id>` and `card/<id>` carry opaque submitter provenance (`--owner` / `MQ_OWNER` and `--session` / `MQ_SESSION`, e.g. `agy:<conv-id>`, `claude:<session-id>`, `codex:<thread-id>`), any harness can choose the cheapest recovery path without coupling `git-mq` to a specific agent runtime:

- **Mechanical failures** *(rebase conflicts, unused imports, formatting, missing `#[cfg]` gates)*: A **fresh fixer** claiming via `git mq claim --next` is usually **faster and ~10× cheaper** than reloading a 200k-token historical session — `card/<id>` (`<= 2 KB`) + `git show <sha>` has everything needed.
- **Semantic / design conflicts** *(two green features whose invariants collide)*: **`[hooks] on_fail`** receives `MQ_FAILURE_JSON`, `MQ_SUBMITTED_BY`, and `MQ_SESSION`, so a 3-line hook can wake or resume the original session (which still holds the design "why") while still allowing TTL-bounded fallback to a fresh fixer if the original session is gone.

---

## 5. Failure Modes & Concurrency Guarantees

| Scenario | Behavior & Guarantee |
|---|---|
| **External push to `main` mid-build** | Runner's `--force-with-lease` on `main` fails cleanly (`StaleLease`). Runner fetches new `main`, rebases the batch, re-verifies, and pushes. `main` is never overwritten. |
| **Two machines run `git mq drain` at once** | `refs/mq/runner/lease` (atomic CAS with ~60 s TTL heartbeat) lets only one runner test at a time; if that runner loses power, a standby runner takes over after TTL expiry. Even without the lease, `--force-with-lease` on `main` guarantees target safety. |
| **Fixer claims a failure, then crashes or sleeps** | `claimed/<id>` carries `expires_at`. Once expired, another fixer atomically steals the lease with `--force-with-lease=refs/mq/claimed/<id>:<expired-sha>`. |
| **Concurrent `submit` / `pause` / `cancel` during an active drain** | Local `DrainLock` (coarse, drain-only) is strictly separated from `StateLock` (microsecond atomic RMW on `state.json`, verified in `formal/tla/StateLock.tla`). Control-plane commands never block on builds and never suffer lost updates. |
| **`cancel` on an item currently in `Testing`** | Rejected cleanly under `StateLock` so a cancelled commit cannot race onto `main`. |
| **`SIGKILL` on a drain runner mid-batch** | OS kernel releases `DrainLock` immediately; the next drain recovers orphaned `Testing` items whose queue ref still exists back to `Queued` (`t15` + `StateLock.tla`). |

---

## 6. Real Queuing & Git-Protocol Scale Math

### Throughput Ceiling

Git ref push overhead (`~0.5 s` on GitHub, `~30–80 ms` on a LAN SSH/Forgejo mirror) is `< 1%` of typical build time. In practice, **throughput is governed by warm verify time `T_verify` and batch size `B`**, not by Git:

$$\text{max landings/hr} \approx \frac{B \times 3600}{T_{\text{verify}}(B)}$$

| Workload | Warm `T_verify` | Batch size `B` | Effective throughput | Per-agent `submit` latency |
|---|---|---|---|---|
| **Fast incremental** *(Cargo / TS / unit suite)* | `20–30 s` | `4–8` | **~400–900 commits/hr** | `0.3–0.8 s` (GitHub) / `~50 ms` (LAN) |
| **Heavy multi-platform + RBE** *(400+ targets)* | `60–120 s` | `8–16` | **~250–500 commits/hr** | `0.3–0.8 s` (GitHub) / `~50 ms` (LAN) |
| **Very slow E2E suite** | `5 min` | `16` | **~150–190 commits/hr** | `0.3–0.8 s` |

Because every worker pushes its own unique `refs/mq/queue/<id>` + `meta/<id>`, **submits never contend with each other or with an active drain**.

### Real Scaling Walls & Escape Hatches

1. **`github.com` secondary rate limits:**
   - **Sweet spot on `github.com`:** **1–20 machines, ~50–150 parallel agents, up to ~200–300 commits/hr** (`< 0.1` pushes/sec).
   - **Polling trap:** 50 machines all running `git mq watch` polling GitHub every `1 s` will trip rate limits from *polling*, not landing. Default remote poll interval should be `>= 5–10 s` with jitter.
   - **10× escape hatch (`queue_remote = "mq"`):** Point `refs/mq/*` at a bare SSH Git repo or Forgejo box on the same LAN as your build farm (`~30 ms` pushes, 5–10 pushes/sec, `1,000+` agents), while pushing only verified `main` to GitHub.
2. **Active ref count & local `state.json` compaction:**
   - Landed and discarded items delete all their `refs/mq/*` refs atomically, keeping advertised refs at `~2 * queue_depth + 3 * open_failures` (typically `< 100` refs, `< 10 KB`). Add `git mq gc --older-than 7d` to expire abandoned failures.
   - Compact `state.json` to retain the latest ~200 terminal items while keeping `events.jsonl` append-only so local `StateLock` RMW stays sub-millisecond over months of use.
3. **Commit failure rate vs. batch size:**
   - At individual failure rate $p$, a batch of size $B$ passes first-try with probability $(1 - p)^B$ (at $p = 5\%$, $B = 8 \implies 66\%$ first-try pass, ~4.5× throughput speedup). During red streaks, `adaptive_batch = true` shrinks $B$ toward 1 automatically.
4. **Exclusive failover runner lease vs. speculative pipelined trains:**
   - A single exclusive `refs/mq/runner/lease` gives **high availability + failover + 100% warm-cache locality**, *not* 2× throughput.
   - True parallel speculative trains (Runner 2 speculatively verifying Batch 2 on top of Batch 1 across a second warm box) are explicitly **out of scope** until a single warm runner + RBE cluster saturates.

---

## 7. Implementation Checklist (When Resuming Setups 3 & 4)

1. **`refs/mq/meta/<id>`:** Under `queue_sync = "remote"`, create an unsigned orphan commit (`-c commit.gpgsign=false`) with `{ priority, after, submitted_by, session, submitted_at }` and push `queue/<id>` + `meta/<id>` in one `git push --atomic`. Rehydrate in `reconcile_queue_refs`, delete `meta/<id>` on land/cancel.
2. **`refs/mq/card/<id>`:** Under `queue_sync = "remote"`, push the `<= 2 KB` JSON `FailureReport` as an unsigned orphan commit at `refs/mq/card/<id>` alongside `refs/mq/failed/<id>`. Read remote `card/*` in `load_failures` and `claim_failure`.
3. **Scoped remote fetch in `status`, `watch`, `failures`:** Under `queue_sync = "remote"`, run a scoped fetch of `refs/mq/*` and `refs/heads/<target>` with jittered `>= 5 s` remote poll interval in `watch`.
4. **Optional `queue_remote`:** Support `[queue] queue_remote = "mq"` distinct from `remote = "origin"` so large fleets can keep `refs/mq/*` on a LAN Git mirror while landing `main` to GitHub.
5. **Remote runner lease (`refs/mq/runner/lease`):** Reuse `cas_update_ref` + background heartbeat thread renewing every `ttl / 3` seconds during `drain_once`; exit cleanly when another runner holds an unexpired lease.
6. **Ref & state hygiene:** Add `git mq gc --older-than <dur>` for stale `refs/mq/failed/*` + `card/*` and compact terminal `state.json` items beyond ~200 entries.
7. **Formal verification & TDD:**
   - Add `formal/tla/RunnerLease.tla` (or extend `ClaimLease.tla`) proving single-active-runner mutual exclusion + crash failover under heartbeat TTL.
   - Add a 2-clone multi-machine integration test (`t17_multi_machine_submit_drain_claim_replace_across_clones`) using two completely separate clones sharing one bare `origin.git` (zero shared filesystem).
