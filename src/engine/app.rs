use anyhow::{anyhow, bail, Result};
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

use crate::core::impact::{overlap_detail, ItemImpact};
use crate::core::state::{ItemState, QueueItem};
use crate::engine::claim::{blocked_items, reap_expired_owners};
use crate::engine::config::{load_trusted_config, load_trusted_target_config};
use crate::engine::dir_watch::DirWatcher;
use crate::engine::fixer::WatchGuard;
use crate::engine::git::GitRepo;
use crate::engine::impact::analyze_batch;
use crate::engine::lock::{DrainLock, MqPaths};
use crate::engine::metrics::{self, now_unix, MetricsEvent};
use crate::engine::queue::{
    detect_inflight_overlaps, maybe_spawn_auto_drain, submit_item, OverlapWarning, SubmitOptions,
};
use crate::engine::store::load_state;
use crate::engine::sync::latest_target_sha;
use crate::engine::wt;

/// Outcome returned by `watch_item` once the watched queue item reaches a terminal state.
#[derive(Debug, Clone)]
pub enum WatchOutcome {
    Landed(Box<QueueItem>),
    Quarantined {
        item: Box<QueueItem>,
        failure_card_json: Option<String>,
    },
}

/// Output of `submit_with_side_effects` shared between CLI and MCP handlers.
pub struct SubmitResult {
    pub item: QueueItem,
    pub overlaps: Vec<OverlapWarning>,
    pub auto_drain_spawned: bool,
    pub watch_guard: Option<WatchGuard>,
}

/// Submit an item, adopt an optional wait guard, detect overlaps, trigger auto-drain, and record metrics.
pub fn submit_with_side_effects(
    repo: &GitRepo,
    paths: &MqPaths,
    opts: &SubmitOptions,
    force_drain: bool,
) -> Result<SubmitResult> {
    let item = submit_item(repo, paths, opts)?;
    let watch_guard = opts
        .register_watcher_pid
        .map(|_| WatchGuard::adopt(&paths.root, &item.id));

    let (auto_drain_cfg, target_branch_for_overlap, batch_sz_for_overlap) =
        load_trusted_target_config(repo, opts.local_only)
            .map(|(cfg, _, _, tb)| (cfg.queue.auto_drain, tb, cfg.queue.batch_size))
            .unwrap_or((false, String::new(), 4));
    let overlaps = detect_inflight_overlaps(
        repo,
        paths,
        &target_branch_for_overlap,
        batch_sz_for_overlap,
        &item,
    );
    let auto_drain_spawned = if auto_drain_cfg || force_drain {
        maybe_spawn_auto_drain(repo, paths, opts.local_only).unwrap_or(false)
    } else {
        false
    };

    metrics::record(
        &metrics::repo_metrics_path(&paths.root),
        &MetricsEvent::Submit {
            ts: now_unix(),
            repo: repo.repo_name(),
            stacked: !item.after.is_empty(),
        },
    );

    Ok(SubmitResult {
        item,
        overlaps,
        auto_drain_spawned,
        watch_guard,
    })
}

/// Wait for `id` until it lands or quarantines, enforcing `StackOwnership.tla`
/// liveness: periodically reaping expired upstream owners and waking auto-drain when unblocked.
pub fn watch_item<F>(
    repo: &GitRepo,
    paths: &MqPaths,
    id: &str,
    poll_ms: u64,
    _watch_guard: WatchGuard,
    mut on_blocked: F,
) -> Result<WatchOutcome>
where
    F: FnMut(&str, &str, u64),
{
    watch_item_inner(repo, paths, id, poll_ms, &mut on_blocked)
}

fn watch_item_inner(
    repo: &GitRepo,
    paths: &MqPaths,
    id: &str,
    poll_ms: u64,
    on_blocked: &mut dyn FnMut(&str, &str, u64),
) -> Result<WatchOutcome> {
    // A waiter is the actor that StackOwnership.tla's fairness relies on: while blocked it reaps
    // expired owners upstream and keeps a drain running once something is ready.
    let auto_drain = load_trusted_config(repo, None, None, None)
        .map(|(c, _)| c.queue.auto_drain)
        .unwrap_or(false);
    let wake_path = paths.wake_path(id);
    let mut watcher = DirWatcher::new_dirs(&[wake_path.as_path()]).ok();
    let poll_fallback = Duration::from_millis(poll_ms.max(25));
    let tick_interval = Duration::from_secs(3);
    let mut last_tick: Option<Instant> = None;
    let mut announced_block: Option<String> = None;

    loop {
        let tick_due = last_tick.is_none_or(|t| t.elapsed() >= tick_interval);
        if tick_due {
            last_tick = Some(Instant::now());
            let _ = reap_expired_owners(repo, paths, false);
        }
        if let Some(ref mut w) = watcher {
            w.drain_pending();
        }
        let state = load_state(paths, repo, "", "", 4);
        if tick_due
            && state
                .items
                .iter()
                .any(|i| i.id == id && matches!(i.state, ItemState::Queued))
        {
            let blocked = blocked_items(paths, &state);
            match blocked.iter().find(|(b, _)| b == id) {
                Some((_, by)) => {
                    if announced_block.as_deref() != Some(by.as_str()) {
                        let owner = state.items.iter().find(|i| &i.id == by);
                        let owner_label = owner
                            .and_then(|o| o.owner.as_deref().or(o.submitted_by.as_deref()))
                            .unwrap_or("unknown");
                        let expires_at = owner.and_then(|o| o.owner_expires_at).unwrap_or(0);
                        on_blocked(by, owner_label, expires_at);
                    }
                    announced_block = Some(by.clone());
                }
                None => {
                    if auto_drain && !DrainLock::is_held(paths) {
                        let _ = maybe_spawn_auto_drain(repo, paths, false);
                    }
                }
            }
        }
        let mut item_is_live = false;
        if let Some(item) = state.items.iter().find(|i| i.id == id) {
            match &item.state {
                ItemState::Landed => return Ok(WatchOutcome::Landed(Box::new(item.clone()))),
                ItemState::Quarantined(_) => {
                    let failure_card_json = crate::engine::ledger_io::load_failure_card_json(paths, id);
                    return Ok(WatchOutcome::Quarantined {
                        item: Box::new(item.clone()),
                        failure_card_json,
                    });
                }
                ItemState::Queued | ItemState::Testing => {
                    item_is_live = true;
                }
            }
        }
        // Formally verified EnsureBell step (core::wake): if the live item's doorbell was
        // missing when we armed, create it via O_CREAT|O_EXCL, arm kqueue, and re-read
        // ledger.log BEFORE sleeping (strict arm-before-read).
        if item_is_live {
            if let Some(ref mut w) = watcher {
                if !w.has_active_watch()
                    && crate::engine::ledger_io::ensure_wake_bell_if_missing(paths, id).is_ok()
                {
                    w.drain_pending();
                    if w.has_active_watch() {
                        continue;
                    }
                }
            }
        }
        let max_wait =
            last_tick.map_or(tick_interval, |t| tick_interval.saturating_sub(t.elapsed()));
        match watcher {
            Some(ref mut w) => {
                w.wait_or_poll(max_wait, poll_fallback);
            }
            None => std::thread::sleep(max_wait.min(poll_fallback)),
        }
    }
}

/// Build structured queue status JSON shared by `git mq status` and MCP `mq_status`.
pub fn build_status_json(repo: &GitRepo, paths: &MqPaths) -> Result<serde_json::Value> {
    let (cfg, _, remote, target_branch) = load_trusted_target_config(repo, false)?;
    let _ = wt::auto_renew_if_active(repo, paths, &cfg);
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    let _lock = crate::engine::lock::StateLock::acquire_blocking(paths)?;
    let state = crate::engine::store::strict_state(
        paths,
        repo,
        &target_branch,
        &target_sha,
        cfg.queue.batch_size,
    )?;
    let behind_target = repo.commits_behind(&state.target_sha);
    let stats = state.compute_stats();
    let queued = state
        .items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Queued))
        .count();
    let testing = state
        .items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Testing))
        .count();
    let landed = state
        .items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Landed))
        .count();
    let quarantined = state
        .items
        .iter()
        .filter(|i| i.state.is_active_failure())
        .count();
    let blocked: Vec<serde_json::Value> = blocked_items(paths, &state)
        .into_iter()
        .map(|(item_id, by)| {
            let anc = state.items.iter().find(|i| i.id == by);
            serde_json::json!({
                "item_id": item_id,
                "blocked_by": by,
                "owner": anc.and_then(|a| a.owner.clone().or_else(|| a.submitted_by.clone())),
                "owner_expires_at": anc.and_then(|a| a.owner_expires_at),
            })
        })
        .collect();
    let next_action = if behind_target > 0 && queued == 0 && quarantined == 0 {
        format!(
            "Run `git mq sync` to rebase onto {target_branch} ({behind_target} commits behind)."
        )
    } else {
        state.next_action()
    };
    let mut active_locks: Vec<serde_json::Value> = Vec::new();
    for lease in wt::lease::strict_leases(paths)? {
        if lease.state == wt::LeaseState::Reaped || lease.landed || lease.locks.is_empty() {
            continue;
        }
        for scope in &lease.locks {
            active_locks.push(serde_json::json!({
                "scope": scope,
                "lease": lease.name,
                "owner": lease.owner,
                "state": lease.state.as_str(),
                "path": lease.display_path(),
            }));
        }
    }
    let ledger = crate::engine::ledger_io::ledger_golden_signals(paths).ok();
    let drain_lock_held = DrainLock::is_held(paths);
    Ok(serde_json::json!({
        "repo": state.repo_name,
        "target_branch": state.target_branch,
        "target_sha": state.target_sha,
        "behind_target": behind_target,
        "paused": state.paused,
        "daemon_pid": state.daemon_pid,
        "drain_lock_held": drain_lock_held,
        "counts": {
            "queued": queued,
            "blocked": blocked.len(),
            "testing": testing,
            "landed": landed,
            "quarantined": quarantined
        },
        "blocked": blocked,
        "locks": active_locks,
        "active_batch": state.active_batch,
        "stats": stats,
        "ledger": ledger,
        "next_action": next_action,
        "items": state.items,
    }))
}

/// Evaluate configured `[impact]` for one or two Git refs against the trusted target branch.
pub fn build_impact_json(
    repo: &GitRepo,
    paths: &MqPaths,
    ref_a: &str,
    ref_b: Option<&str>,
    local_only: bool,
) -> Result<serde_json::Value> {
    let (cfg, _, remote, target_branch) = load_trusted_target_config(repo, local_only)?;
    let impact_cfg = cfg
        .impact
        .as_ref()
        .ok_or_else(|| anyhow!("no [impact] section configured in .mq.toml"))?;
    let base_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    if base_sha.is_empty() {
        bail!("cannot resolve target branch '{target_branch}'");
    }

    let Some(_drain_lock) = DrainLock::try_acquire(paths)? else {
        bail!("drain is currently active and holds the MQ worktree lock; retry after current batch finishes");
    };

    let wt_path = if cfg.worktree.path.trim().is_empty() {
        paths.default_worktree.clone()
    } else {
        PathBuf::from(&cfg.worktree.path)
    };
    repo.prepare_warm_worktree(&wt_path, &base_sha, cfg.worktrees.backend)?;

    let diff_against_base = |sha: &str| -> Vec<String> {
        let spec = format!("{base_sha}...{sha}");
        Command::new("git")
            .arg("-C")
            .arg(&wt_path)
            .args(["diff", "--name-only", &spec])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(ToOwned::to_owned)
                    .collect()
            })
            .unwrap_or_default()
    };

    let sha_a = repo.rev_parse(ref_a)?;
    let paths_a = diff_against_base(&sha_a);
    let mut changes = vec![("a".to_string(), paths_a.clone())];

    let b_info = if let Some(rb) = ref_b {
        let sha_b = repo.rev_parse(rb)?;
        let paths_b = diff_against_base(&sha_b);
        changes.push(("b".to_string(), paths_b.clone()));
        Some((rb.to_string(), sha_b, paths_b))
    } else {
        None
    };

    let map = analyze_batch(impact_cfg, &wt_path, &base_sha, &changes);
    let imp_a = map
        .get("a")
        .cloned()
        .unwrap_or_else(|| ItemImpact::barrier("missing impact result"));

    if let Some((rb_label, sha_b, paths_b)) = b_info {
        let imp_b = map
            .get("b")
            .cloned()
            .unwrap_or_else(|| ItemImpact::barrier("missing impact result"));
        let overlap = overlap_detail(&paths_a, &imp_a, &paths_b, &imp_b);
        Ok(serde_json::json!({
            "target_branch": target_branch,
            "base_sha": base_sha,
            "a": { "ref": ref_a, "sha": sha_a, "paths": paths_a, "impact": imp_a },
            "b": { "ref": rb_label, "sha": sha_b, "paths": paths_b, "impact": imp_b },
            "independent": overlap.independent,
            "barrier_involved": overlap.barrier_involved,
            "overlapping_paths": overlap.overlapping_paths,
            "overlapping_affected": overlap.overlapping_affected,
        }))
    } else {
        Ok(serde_json::json!({
            "target_branch": target_branch,
            "base_sha": base_sha,
            "a": { "ref": ref_a, "sha": sha_a, "paths": paths_a, "impact": imp_a },
        }))
    }
}
