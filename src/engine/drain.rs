use anyhow::{bail, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use crate::core::bisect::{run_bisect_with_plan, BatchCheck, BisectDecision};
use crate::core::impact::{FullVerifyReason, NonEmptyTargets, VerifyPlan, VerifyPlanMode};
use crate::core::scheduler::{
    adaptive_batch_size, batch_deps_respected, coalesce_should_wake_early, decide_coalesce,
    select_batch_with_impact, select_batch_with_leases, select_fast_lane_overtake,
    CoalesceDecision, DepResolver, ImpactSchedulePolicy, LeaseDepContext,
};
use crate::core::state::{
    ActiveBatch, BisectNode, GateProgress, ItemState, Priority, QuarantineReason, QueueItem,
    QueueState,
};
use crate::engine::claim::reap_expired_owners_in_state;
use crate::engine::config::{load_trusted_config, ImpactScheduleMode, MqConfig};
use crate::engine::executor::{build_executor, GateExecutor, TrustTier};
use crate::engine::git::{ApplyResult, GitRepo, PushOutcome};
use crate::engine::impact::{
    analyze_batch_changes, are_independent, BarrierClass, ImpactChange, ImpactFileChange,
    ImpactMode, ItemImpact,
};
use crate::engine::lock::{DrainLock, FastLaneLock, MqPaths, DEFAULT_MAX_LOCAL_BLOB_SHAS};
use crate::engine::metrics::now_unix;
use crate::engine::otel::{now_unix_nanos, BatchTracer};
use crate::engine::queue::{
    cancel_in_state, dispatch_failure, quarantine_item, record_landed, FailureDispatch,
};
use crate::engine::runner::{run_gates, DagVerdict, GateRunContext};
use crate::engine::store::{load_state, update_state};
use crate::engine::wt;

/// Options for `git mq drain`.
#[derive(Debug, Clone, Default)]
pub struct DrainOptions {
    pub once: bool,
    pub allow_coalesce: bool,
    pub push: bool,
    pub batch_size: Option<usize>,
    pub verify_cmd: Option<String>,
    pub worktree: Option<PathBuf>,
    pub local_only: bool,
    pub config_override: Option<PathBuf>,
}

/// Summary returned by one drain cycle.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DrainReport {
    pub target_branch: String,
    pub target_sha: String,
    pub batch_number: u64,
    pub landed: Vec<String>,
    pub quarantined: Vec<String>,
    pub verify_calls: usize,
    pub paused: bool,
    pub pending_approval: bool,
    pub next_action: String,
}

impl DrainReport {
    /// True iff this drain cycle settled at least one item (guards `drain --once --until-empty`
    /// against looping infinitely on zero-progress deferred batches).
    pub fn should_continue_until_empty(&self) -> bool {
        if self.paused || self.pending_approval {
            return false;
        }
        !self.landed.is_empty() || !self.quarantined.is_empty()
    }
}

#[derive(Debug, Clone)]
pub struct BatchFailDetail {
    pub reason: QuarantineReason,
    pub gate: String,
    pub exit_code: Option<i32>,
    pub summary: String,
    pub tail: String,
    pub log_path: String,
    pub base_sha: String,
    pub failed_targets: Vec<String>,
    pub passed_targets: Vec<String>,
    pub conflicted_files: Vec<String>,
}

/// Resolve whether remote sync should be used for the target branch (`origin/main`).
pub fn effective_remote(repo: &GitRepo, cfg: &MqConfig, local_only: bool) -> Option<String> {
    if local_only {
        return None;
    }
    if repo.has_remote(&cfg.queue.remote) {
        Some(cfg.queue.remote.clone())
    } else {
        None
    }
}

/// Resolve whether ephemeral `refs/mq/*` refs should be pushed/fetched on `remote`.
/// Returns `None` under the default `queue_sync = "local"` so submits/claims stay local (~15 ms).
pub fn effective_queue_remote(repo: &GitRepo, cfg: &MqConfig, local_only: bool) -> Option<String> {
    if !cfg.queue.sync_queue_refs() {
        return None;
    }
    effective_remote(repo, cfg, local_only)
}

/// Run a single locked drain pass: reconcile refs, schedule batch, bisect & land atomically.
pub fn drain_once(repo: &GitRepo, paths: &MqPaths, opts: &DrainOptions) -> Result<DrainReport> {
    paths.ensure_dirs()?;

    let Some(_lock) = DrainLock::try_acquire(paths)? else {
        if let Some(report) = try_fast_lane_overtake(repo, paths, opts)? {
            return Ok(report);
        }
        bail!("another git-mq drain process holds the lock");
    };

    let (boot_cfg, _) =
        load_trusted_config(repo, None, opts.config_override.as_deref(), opts.verify_cmd.as_deref())?;
    let remote = effective_remote(repo, &boot_cfg, opts.local_only);
    let target_branch =
        repo.detect_target_branch(remote.as_deref(), &boot_cfg.queue.target_branch)?;

    let mut total_landed: Vec<String> = Vec::new();
    let mut total_quarantined: Vec<String> = Vec::new();
    let mut total_calls: usize = 0;
    let mut pending_approval = false;
    let mut coalesced = false;
    let mut coalesce_slept_secs = 0.0f64;
    let mut coalesce_window_ns: Option<(u128, u128)> = None;
    let mut max_logs = boot_cfg.queue.max_logs;

    let mut push_attempts = 0usize;
    let mut cached_exec: Option<(String, MqConfig, Box<dyn GateExecutor>)> = None;
    while push_attempts < 4 {
        let mut base_sha = match remote.as_deref() {
            Some(rem) => repo.fetch_queue_and_target(
                rem,
                &target_branch,
                &boot_cfg.queue.normalized_ref_prefix(),
                boot_cfg.queue.sync_queue_refs(),
            )?,
            None => repo.rev_parse(&format!("refs/heads/{target_branch}"))?,
        };

        // TRUST INVARIANT: always load `.mq.toml` from the trusted target branch commit `base_sha`.
        let (cfg, _) = load_trusted_config(
            repo,
            Some(&base_sha),
            opts.config_override.as_deref(),
            opts.verify_cmd.as_deref(),
        )?;
        max_logs = cfg.queue.max_logs;
        let queue_remote = effective_queue_remote(repo, &cfg, opts.local_only);
        if cfg.queue.sync_queue_refs() && !boot_cfg.queue.sync_queue_refs() {
            if let Some(rem) = queue_remote.as_deref() {
                repo.fetch_ref_prefix(rem, &cfg.queue.normalized_ref_prefix());
            }
        }

        // Sweep expired worktree leases at the start of each drain cycle (no-op if wt unused).
        wt::sweep_expired_leases(repo, paths, &cfg, &base_sha)?;
        let wt_path = resolve_worktree_path(opts, &cfg, paths);

        let (pre_impact_secs, mut pre_paths_map, mut pre_impact_map) =
            pre_analyze_impact(repo, paths, &cfg, &wt_path, &target_branch, &base_sha);

        // Phase 1 (short StateLock RMW): reconcile refs, reap expired owners, select batch.
        let mut phase1_quarantined_items: Vec<FailureDispatch> = Vec::new();
        let mut phase1_cancelled_items: Vec<QueueItem> = Vec::new();
        let phase1 = update_state(paths, repo, &target_branch, &base_sha, cfg.queue.batch_size, |state| {
            let prev_slow_items: HashSet<String> = state
                .active_batch
                .as_ref()
                .map(|ab| ab.items.iter().cloned().collect())
                .unwrap_or_default();
            state.active_batch = None;
            reconcile_queue_refs(repo, paths, &cfg, state, &prev_slow_items)?;
            if state.paused {
                return Ok(Phase1::Paused(state.batch_counter, state.next_action()));
            }
            phase1_cancelled_items.extend(reap_expired_owners_in_state(
                repo,
                paths,
                &cfg,
                queue_remote.as_deref(),
                state,
                now_unix(),
            )?);

            let configured_batch = opts.batch_size.unwrap_or(cfg.queue.batch_size).max(1);
            let eff_batch = adaptive_batch_size(
                configured_batch,
                cfg.queue.adaptive_batch,
                state.consecutive_failures,
            );
            state.effective_batch_size = eff_batch;

            let lease_ctx = wt::build_lease_dep_context_for_state(paths, state);
            let plan = select_plan(&cfg, state, eff_batch, &lease_ctx, &pre_impact_map);
            let cascade: Vec<(String, QuarantineReason, String)> = plan
                .dep_cancelled
                .iter()
                .map(|(id, anc)| (id.clone(), QuarantineReason::Cancelled, format!("parent {anc} cancelled")))
                .collect();
            let cancelled_now = cancel_in_state(repo, paths, &cfg, queue_remote.as_deref(), state, &cascade)?;
            total_quarantined.extend(cancelled_now.iter().map(|i| i.id.clone()));
            phase1_cancelled_items.extend(cancelled_now);
            quarantine_dep_issues(
                repo,
                paths,
                &cfg,
                queue_remote.as_deref(),
                state,
                &base_sha,
                &plan.dep_cycles,
                QuarantineReason::DepCycle,
                "dependency cycle detected in --after graph",
                &mut total_quarantined,
                &mut phase1_quarantined_items,
            )?;

            if plan.batch.is_empty() {
                state.active_batch = None;
                return Ok(Phase1::Empty);
            }
            if let CoalesceDecision::WaitSecs(wait_secs) = decide_coalesce(
                opts.allow_coalesce,
                coalesced,
                cfg.queue.coalesce_secs,
                eff_batch,
                &plan,
                &state.items,
                now_unix(),
            ) {
                state.active_batch = None;
                return Ok(Phase1::Coalesce {
                    wait_secs,
                    eff_batch,
                });
            }

            state.batch_counter += 1;
            let batch_number = state.batch_counter;
            let by_id: HashMap<&str, &QueueItem> =
                state.items.iter().map(|i| (i.id.as_str(), i)).collect();
            let batch_items: Vec<QueueItem> = plan
                .batch
                .iter()
                .filter_map(|id| by_id.get(id.as_str()).map(|i| (*i).clone()))
                .collect();
            for item in &mut state.items {
                if plan.batch.contains(&item.id) {
                    item.state = ItemState::Testing;
                }
            }
            state.active_batch = Some(ActiveBatch {
                batch_number,
                items: plan.batch.clone(),
                base_sha: base_sha.clone(),
                started_at: now_unix(),
                gates: cfg
                    .gates
                    .iter()
                    .map(|g| GateProgress {
                        name: g.name.clone(),
                        status: "pending".into(),
                        elapsed_secs: 0,
                    })
                    .collect(),
                current_gate: None,
                bisect_tree: Some(BisectNode {
                    items: plan.batch.clone(),
                    outcome: "testing".into(),
                    children: Vec::new(),
                }),
                fast_lane_overtakes: 0,
            });
            Ok(Phase1::Batch {
                batch_number,
                batch_items,
            })
        })?;

        for q_item in &phase1_quarantined_items {
            dispatch_failure(repo, paths, &cfg, q_item, &base_sha)?;
        }
        for c_item in &phase1_cancelled_items {
            let _ = wt::on_item_cancelled(paths, &cfg, c_item);
        }

        let (batch_number, batch_items) = match phase1 {
            Phase1::Paused(batch_number, next_action) => {
                return Ok(DrainReport {
                    target_branch,
                    target_sha: base_sha,
                    batch_number,
                    landed: total_landed,
                    quarantined: total_quarantined,
                    verify_calls: total_calls,
                    paused: true,
                    pending_approval: false,
                    next_action,
                });
            }
            Phase1::Coalesce { wait_secs, eff_batch } => {
                coalesced = true;
                let c_start = now_unix_nanos();
                coalesce_slept_secs +=
                    wait_coalesce(repo, paths, &target_branch, &base_sha, cfg.queue.batch_size, wait_secs, eff_batch);
                let c_end = now_unix_nanos();
                coalesce_window_ns = Some((
                    coalesce_window_ns.map_or(c_start, |(s, _)| s),
                    c_end,
                ));
                continue;
            }
            Phase1::Empty => break,
            Phase1::Batch { batch_number, batch_items } => (batch_number, batch_items),
        };

        let item_traceparents: Vec<String> = batch_items
            .iter()
            .filter_map(|i| i.traceparent.clone())
            .collect();
        let batch_tracer = BatchTracer::start(
            &paths.logs_dir,
            batch_number,
            repo.repo_name(),
            &item_traceparents,
        );
        if let Some((cs, ce)) = coalesce_window_ns.take() {
            batch_tracer.record_span(
                "coalesce",
                cs,
                ce,
                true,
                vec![("git_mq.coalesce_secs".into(), format!("{coalesce_slept_secs:.2}"))],
            );
        }

        let mut stale_lease_hit = false;
        let allow_push = cfg.queue.push_policy != "approve" || opts.push;
        let mut quarantined_in_bisect: HashSet<String> = HashSet::new();

        let impact_span = batch_tracer.start_stage(
            "impact",
            vec![("git_mq.batch_size".into(), batch_items.len().to_string())],
        );
        let (impact_secs, item_paths_map, batch_impact_map) = resolve_batch_impact(
            repo,
            paths,
            &cfg,
            &wt_path,
            &target_branch,
            &base_sha,
            &batch_items,
            pre_impact_secs,
            &mut pre_paths_map,
            &mut pre_impact_map,
        );
        let (initial_verify_mode, initial_barrier_class, initial_targets_run) =
            summarize_batch_impact(&batch_items, cfg.impact.as_ref(), &batch_impact_map);
        impact_span.finish(
            true,
            vec![
                ("git_mq.verify_mode".into(), initial_verify_mode.to_string()),
                ("git_mq.targets".into(), initial_targets_run.to_string()),
            ],
        );
        let snap_for_bisect = load_state(paths, repo, &target_branch, &base_sha, cfg.queue.batch_size);
        let bisect_lease_ctx = wt::build_lease_dep_context_for_state(paths, &snap_for_bisect);

        // Phase 2 (NO StateLock held across slow git/build/test/push I/O).
        let batch_started = std::time::Instant::now();
        let mut total_gate_secs = 0.0f64;
        let mut total_gate_retries = 0usize;
        let mut batch_custom_metrics: BTreeMap<String, serde_json::Value> = Default::default();
        let mut spec_landed_ids: Vec<String> = Vec::new();
        let mut spec_verify_calls = 0usize;
        let top_level_len = batch_items.len();
        let outcome = run_bisect_with_plan(
            &batch_items,
            cfg.queue.bisect_mode(),
            &|it| it.id.clone(),
            &mut |sub: &[QueueItem]| {
                verify_and_land_sub_batch(
                    repo,
                    paths,
                    opts,
                    &wt_path,
                    remote.as_deref(),
                    &target_branch,
                    batch_number,
                    allow_push,
                    sub.len() == top_level_len,
                    &cfg,
                    &batch_impact_map,
                    sub,
                    &mut base_sha,
                    &mut quarantined_in_bisect,
                    &mut total_gate_secs,
                    &mut total_gate_retries,
                    &mut batch_custom_metrics,
                    &mut pending_approval,
                    &mut stale_lease_hit,
                    &mut cached_exec,
                    &mut spec_landed_ids,
                    &mut spec_verify_calls,
                    &batch_tracer,
                )
            },
            &mut |sub: &[QueueItem], fail: &BatchFailDetail| {
                advise_split_by_impact(
                    sub,
                    fail,
                    &item_paths_map,
                    &batch_impact_map,
                    &snap_for_bisect.items,
                    &bisect_lease_ctx,
                )
            },
        );

        // Phase 3: commit quarantined/remaining/stats deltas and settle worktrees.
        total_calls += outcome.verify_calls + spec_verify_calls;
        total_landed.extend(outcome.landed.iter().map(|i| i.id.clone()));
        total_landed.extend(spec_landed_ids);
        settle_batch_outcome(
            repo,
            paths,
            &cfg,
            queue_remote.as_deref(),
            &target_branch,
            &base_sha,
            batch_number,
            &batch_items,
            &outcome,
            batch_started.elapsed().as_secs_f64(),
            initial_verify_mode,
            initial_barrier_class,
            impact_secs,
            total_gate_secs,
            coalesce_slept_secs,
            initial_targets_run,
            total_gate_retries,
            batch_custom_metrics,
            &mut total_quarantined,
        )?;
        batch_tracer.finish(
            outcome.quarantined.is_empty(),
            vec![
                ("git_mq.landed".into(), outcome.landed.len().to_string()),
                ("git_mq.quarantined".into(), outcome.quarantined.len().to_string()),
                ("git_mq.verify_calls".into(), outcome.verify_calls.to_string()),
                ("git_mq.verify_mode".into(), initial_verify_mode.to_string()),
            ],
        );
        coalesce_slept_secs = 0.0;

        if stale_lease_hit {
            let made_progress = !outcome.landed.is_empty()
                || !outcome.quarantined.is_empty()
                || outcome.verify_calls > 0;
            if !made_progress {
                break;
            }
            push_attempts += 1;
            continue;
        }
        break;
    }

    let _ = prune_old_logs(&paths.logs_dir, max_logs);
    let final_state = load_state(paths, repo, &target_branch, "", boot_cfg.queue.batch_size);
    Ok(DrainReport {
        target_branch,
        target_sha: final_state.target_sha.clone(),
        batch_number: final_state.batch_counter,
        landed: total_landed,
        quarantined: total_quarantined,
        verify_calls: total_calls,
        paused: final_state.paused,
        pending_approval,
        next_action: final_state.next_action(),
    })
}

enum Phase1 {
    Paused(u64, String),
    Coalesce { wait_secs: u64, eff_batch: usize },
    Empty,
    Batch { batch_number: u64, batch_items: Vec<QueueItem> },
}

fn pre_analyze_impact(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    wt_path: &std::path::Path,
    target_branch: &str,
    base_sha: &str,
) -> (f64, HashMap<String, Vec<String>>, HashMap<String, ItemImpact>) {
    let Some(impact_cfg) = cfg
        .impact
        .as_ref()
        .filter(|c| c.schedule == ImpactScheduleMode::Auto)
    else {
        return (0.0, HashMap::new(), HashMap::new());
    };
    let snap = load_state(paths, repo, target_branch, base_sha, cfg.queue.batch_size);
    if snap.paused {
        return (0.0, HashMap::new(), HashMap::new());
    }
    let snap_leases = wt::build_lease_dep_context_for_state(paths, &snap);
    let preview = select_batch_with_leases(&snap.items, usize::MAX, &snap_leases);
    if preview.batch.len() <= 1 {
        return (0.0, HashMap::new(), HashMap::new());
    }
    let pre_start = std::time::Instant::now();
    let _ = repo.prepare_warm_worktree(wt_path, base_sha, cfg.worktrees.backend);
    let by_id: HashMap<&str, &QueueItem> =
        snap.items.iter().map(|i| (i.id.as_str(), i)).collect();
    let candidates: Vec<&QueueItem> = preview
        .batch
        .iter()
        .take(64)
        .filter_map(|id| by_id.get(id.as_str()).copied())
        .collect();
    let mut pmap = HashMap::with_capacity(candidates.len());
    let mut changes = Vec::with_capacity(candidates.len());
    for it in candidates {
        let (paths_changed, file_changes) = item_changed_files(repo, wt_path, base_sha, it);
        pmap.insert(it.id.clone(), paths_changed.clone());
        changes.push(ImpactChange {
            id: it.id.clone(),
            paths: paths_changed,
            file_changes,
        });
    }
    let imap = analyze_batch_changes(impact_cfg, wt_path, base_sha, &changes);
    (pre_start.elapsed().as_secs_f64(), pmap, imap)
}

fn select_plan(
    cfg: &MqConfig,
    state: &QueueState,
    eff_batch: usize,
    lease_ctx: &LeaseDepContext,
    pre_impact_map: &HashMap<String, ItemImpact>,
) -> crate::core::scheduler::SchedulePlan {
    match cfg.impact.as_ref() {
        Some(imp_cfg) if imp_cfg.schedule == ImpactScheduleMode::Auto && !pre_impact_map.is_empty() => {
            let policy = ImpactSchedulePolicy {
                fast_lane_max_targets: imp_cfg.fast_lane_max_targets,
                max_defer_secs: imp_cfg.max_defer_secs,
            };
            select_batch_with_impact(
                &state.items,
                eff_batch,
                lease_ctx,
                pre_impact_map,
                &policy,
                now_unix(),
            )
        }
        _ => select_batch_with_leases(&state.items, eff_batch, lease_ctx),
    }
}

fn wait_coalesce(
    repo: &GitRepo,
    paths: &MqPaths,
    target_branch: &str,
    base_sha: &str,
    batch_size: usize,
    wait_secs: u64,
    eff_batch: usize,
) -> f64 {
    let cw = std::time::Instant::now();
    let deadline = cw + Duration::from_secs(wait_secs);
    let mut watcher = crate::engine::dir_watch::DirWatcher::new_dirs(&[&paths.ledger_log, &paths.root]).ok();
    let poll_fallback = Duration::from_millis(250);
    while std::time::Instant::now() < deadline {
        if let Some(ref mut w) = watcher {
            w.drain_pending();
        }
        let snap = load_state(paths, repo, target_branch, base_sha, batch_size);
        let snap_leases = wt::build_lease_dep_context_for_state(paths, &snap);
        if coalesce_should_wake_early(snap.paused, eff_batch, &snap.items, &snap_leases) {
            break;
        }
        let rem = deadline.saturating_duration_since(std::time::Instant::now());
        if rem.is_zero() {
            break;
        }
        match watcher {
            Some(ref mut w) => {
                w.wait_or_poll(rem, poll_fallback);
            }
            None => std::thread::sleep(rem.min(poll_fallback)),
        }
    }
    cw.elapsed().as_secs_f64()
}

#[allow(clippy::too_many_arguments)]
fn resolve_batch_impact(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    wt_path: &std::path::Path,
    target_branch: &str,
    base_sha: &str,
    batch_items: &[QueueItem],
    pre_impact_secs: f64,
    pre_paths_map: &mut HashMap<String, Vec<String>>,
    pre_impact_map: &mut HashMap<String, ItemImpact>,
) -> (f64, HashMap<String, Vec<String>>, HashMap<String, ItemImpact>) {
    let Some(ref impact_cfg) = cfg.impact else {
        return (pre_impact_secs, HashMap::new(), HashMap::new());
    };
    let mut impact_secs = pre_impact_secs;
    let mut pmap: HashMap<String, Vec<String>> = HashMap::with_capacity(batch_items.len());
    let mut imap: HashMap<String, ItemImpact> = HashMap::with_capacity(batch_items.len());
    let mut missing_changes: Vec<ImpactChange> = Vec::new();
    let mut delta_start: Option<std::time::Instant> = None;

    for it in batch_items {
        if let (Some(paths_changed), Some(imp)) =
            (pre_paths_map.remove(&it.id), pre_impact_map.remove(&it.id))
        {
            pmap.insert(it.id.clone(), paths_changed);
            imap.insert(it.id.clone(), imp);
        } else {
            if delta_start.is_none() {
                delta_start = Some(std::time::Instant::now());
                let _ = repo.prepare_warm_worktree(wt_path, base_sha, cfg.worktrees.backend);
            }
            let (paths_changed, file_changes) = item_changed_files(repo, wt_path, base_sha, it);
            pmap.insert(it.id.clone(), paths_changed.clone());
            missing_changes.push(ImpactChange {
                id: it.id.clone(),
                paths: paths_changed,
                file_changes,
            });
        }
    }
    if !missing_changes.is_empty() {
        imap.extend(analyze_batch_changes(impact_cfg, wt_path, base_sha, &missing_changes));
    }
    if let Some(ds) = delta_start {
        impact_secs += ds.elapsed().as_secs_f64();
    }
    let _ = update_state(paths, repo, target_branch, base_sha, cfg.queue.batch_size, |state| {
        for (id, imp) in &imap {
            if let Some(rec) = state.items.iter_mut().find(|i| &i.id == id) {
                rec.impact = Some(imp.summary());
            }
        }
        Ok(())
    });
    (impact_secs, pmap, imap)
}

#[allow(clippy::too_many_arguments)]
fn verify_and_land_sub_batch(
    repo: &GitRepo,
    paths: &MqPaths,
    opts: &DrainOptions,
    wt_path: &std::path::Path,
    remote: Option<&str>,
    target_branch: &str,
    batch_number: u64,
    allow_push: bool,
    allow_speculate: bool,
    cfg: &MqConfig,
    batch_impact_map: &HashMap<String, ItemImpact>,
    sub: &[QueueItem],
    base_sha: &mut String,
    quarantined_in_bisect: &mut HashSet<String>,
    total_gate_secs: &mut f64,
    total_gate_retries: &mut usize,
    batch_custom_metrics: &mut BTreeMap<String, serde_json::Value>,
    pending_approval: &mut bool,
    stale_lease_hit: &mut bool,
    cached_exec: &mut Option<(String, MqConfig, Box<dyn GateExecutor>)>,
    spec_landed_ids: &mut Vec<String>,
    spec_verify_calls: &mut usize,
    batch_tracer: &BatchTracer,
) -> BatchCheck<BatchFailDetail> {
    let dep_snapshot = load_state(paths, repo, target_branch, base_sha, cfg.queue.batch_size);
    let lease_ctx = wt::build_lease_dep_context_for_state(paths, &dep_snapshot);
    if !deps_respected(sub, &dep_snapshot, &lease_ctx, quarantined_in_bisect) {
        return BatchCheck::Deferred;
    }

    // Cache trusted config + executor per base_sha so bisect probes avoid repeated git show/toml parse.
    if cached_exec.as_ref().is_none_or(|(sha, _, _)| sha != base_sha) {
        let (trusted_cfg, _) = match load_trusted_config(
            repo,
            Some(base_sha),
            opts.config_override.as_deref(),
            opts.verify_cmd.as_deref(),
        ) {
            Ok(v) => v,
            Err(e) => return fail_simple(QuarantineReason::Unknown, "config", e.to_string(), base_sha),
        };
        let executor = match build_executor(&trusted_cfg.executor) {
            Ok(ex) => ex,
            Err(e) => {
                return fail_simple(QuarantineReason::Unknown, "executor", e.to_string(), base_sha);
            }
        };
        *cached_exec = Some((base_sha.clone(), trusted_cfg, executor));
    }
    let Some((_, trusted_cfg, executor)) = cached_exec.as_ref() else {
        return fail_simple(QuarantineReason::Unknown, "executor", "missing executor cache".into(), base_sha);
    };

    let prep_span = batch_tracer.start_stage("prepare_worktree", Vec::new());
    if let Err(e) = repo.prepare_warm_worktree(wt_path, base_sha, trusted_cfg.worktrees.backend) {
        prep_span.finish(false, vec![("error".into(), e.to_string())]);
        return fail_simple(QuarantineReason::Unknown, "worktree", e.to_string(), base_sha);
    }
    prep_span.finish(true, Vec::new());

    let apply_span = batch_tracer.start_stage(
        "apply_commits",
        vec![("git_mq.items".into(), sub.len().to_string())],
    );
    let mut candidate_sha = base_sha.clone();
    let mut applied_shas: HashMap<String, String> = HashMap::new();
    for item in sub {
        match repo.apply_item(wt_path, &item.sha, item.base_sha.as_deref(), &trusted_cfg.queue.strategy) {
            Ok(ApplyResult::Applied { head_sha, .. }) => {
                applied_shas.insert(item.id.clone(), head_sha.clone());
                candidate_sha = head_sha;
            }
            Ok(ApplyResult::Conflict { files, stderr }) => {
                apply_span.finish(false, vec![("git_mq.conflict".into(), "true".into())]);
                if sub.len() == 1 {
                    quarantined_in_bisect.insert(item.id.clone());
                }
                let summary = if !files.is_empty() {
                    let noun = if files.len() == 1 { "file" } else { "files" };
                    format!("rebase conflict in {} {noun}", files.len())
                } else if stderr.contains("stale base_sha") {
                    stderr.clone()
                } else {
                    "conflict during apply".into()
                };
                return BatchCheck::Failed(BatchFailDetail {
                    reason: QuarantineReason::RebaseConflict,
                    gate: "rebase".into(),
                    exit_code: None,
                    summary,
                    tail: stderr,
                    log_path: String::new(),
                    base_sha: base_sha.clone(),
                    failed_targets: Vec::new(),
                    passed_targets: Vec::new(),
                    conflicted_files: files,
                });
            }
            Err(e) => {
                apply_span.finish(false, vec![("error".into(), e.to_string())]);
                return fail_simple(QuarantineReason::RebaseConflict, "rebase", e.to_string(), base_sha);
            }
        }
    }
    apply_span.finish(true, vec![("git_mq.candidate_sha".into(), candidate_sha.clone())]);

    // Launch 2-slot speculative lookahead (Slot B) while Slot A runs gates on `candidate_sha`.
    // RAII `SpecSlotHandle::drop` cancels and joins Slot B on any failure/early return so
    // Slot B can never be orphaned (`SpeculativePipeline.tla` NoOrphanSpeculation).
    let mut spec_handle = if trusted_cfg.queue.speculative_pipeline && allow_push && allow_speculate {
        Some(spawn_speculative_slot_b(
            repo.clone(),
            paths.clone(),
            opts.clone(),
            target_branch.to_string(),
            batch_number,
            candidate_sha.clone(),
            sub.iter().map(|i| i.id.clone()).collect(),
            trusted_cfg.queue.batch_size,
        ))
    } else {
        None
    };

    let changed = repo.changed_paths(wt_path, base_sha, &candidate_sha).unwrap_or_default();
    let verify_plan = build_verify_plan(base_sha, &candidate_sha, trusted_cfg, sub, batch_impact_map);
    let analysis_cache_base_dir = paths.analysis_cache_base_dir_for(target_branch);
    let analysis_cache_local_dir = paths.analysis_cache_local_dir(&candidate_sha);
    let dag = match run_gates(
        &trusted_cfg.gates,
        wt_path,
        &paths.logs_dir,
        &paths.current_log,
        &GateRunContext {
            author: (&sub[0]).into(),
            batch_number,
            changed_paths: &changed,
            verify_plan: Some(&verify_plan),
            verify_mode: verify_plan.verify_mode_str(),
            scoped_targets: verify_plan.scoped_targets().map(|t| t.as_slice()),
            target_tags: None,
            full_targets: verify_plan.universe_targets(),
            base_sha: Some(base_sha),
            candidate_sha: Some(&candidate_sha),
            snapshot_dir: Some(&paths.snapshots_dir),
            local_blob_dir: Some(&paths.local_blob_dir),
            analysis_cache_base_dir: Some(&analysis_cache_base_dir),
            analysis_cache_local_dir: Some(&analysis_cache_local_dir),
            trust_tier: TrustTier::Speculative,
            cancel: None,
            otel_tracer: Some(batch_tracer),
        },
        executor.as_ref(),
    ) {
        Ok(d) => {
            *total_gate_secs += d.total_secs;
            *total_gate_retries += d
                .results
                .iter()
                .map(|r| r.attempts.saturating_sub(1) as usize)
                .sum::<usize>();
            for r in &d.results {
                for (k, v) in &r.metrics {
                    batch_custom_metrics.insert(k.clone(), v.clone());
                }
            }
            d
        }
        Err(e) => return fail_simple(QuarantineReason::GateFailed, "dag", format!("{e:#}"), base_sha),
    };

    let gate_progress: Vec<GateProgress> = dag
        .results
        .iter()
        .map(|r| GateProgress {
            name: r.name.clone(),
            status: if r.skipped { "skipped" } else if r.passed { "passed" } else { "failed" }.into(),
            elapsed_secs: r.elapsed_secs.round() as u64,
        })
        .collect();
    let _ = update_state(paths, repo, target_branch, base_sha, cfg.queue.batch_size, |state| {
        if let Some(active) = state.active_batch.as_mut() {
            active.gates = gate_progress;
        }
        Ok(())
    });

    if let DagVerdict::Failed(fg) = dag.verdict {
        if sub.len() == 1 {
            quarantined_in_bisect.insert(sub[0].id.clone());
        }
        return BatchCheck::Failed(BatchFailDetail {
            reason: if fg.timed_out { QuarantineReason::Timeout } else { QuarantineReason::GateFailed },
            gate: fg.name,
            exit_code: fg.exit_code,
            summary: fg.summary,
            tail: fg.tail,
            log_path: fg.log_path.display().to_string(),
            base_sha: base_sha.clone(),
            failed_targets: fg.failed_targets,
            passed_targets: fg.passed_targets,
            conflicted_files: Vec::new(),
        });
    }

    if !allow_push {
        *pending_approval = true;
        return BatchCheck::Aborted;
    }

    // Optional bounded, fail-open `pre_push` hook (runs outside `state.lock` after all gates pass
    // and before `target_branch` advances; e.g., staging `SKR1` for `candidate_sha`).
    if !trusted_cfg.hooks.pre_push.trim().is_empty() {
        let wt_str = wt_path.display().to_string();
        let timeout = trusted_cfg.hooks.pre_push_timeout_secs.max(1);
        let _ = crate::engine::sync::run_hook_envs_bounded(
            &trusted_cfg.hooks.pre_push,
            repo.root(),
            &[
                ("MQ_CANDIDATE_SHA", candidate_sha.as_str()),
                ("MQ_BASE_SHA", base_sha.as_str()),
                ("MQ_WORKTREE_PATH", wt_str.as_str()),
                ("MQ_TARGET_BRANCH", target_branch),
            ],
            timeout,
        );
    }

    // P0.3 hard push invariant: `VerifyPlan` MUST match `(base_sha, candidate_sha, policy_digest)`.
    // Never push a rebased `candidate_sha` or shifted `base_sha` without fresh gate verification!
    if let Err(e) = verify_plan.ensure_valid_for(
        base_sha,
        &candidate_sha,
        &trusted_cfg.verify_policy_digest(),
    ) {
        return fail_simple(QuarantineReason::Unknown, "verify_plan", e.to_string(), base_sha);
    }

    let push_span = batch_tracer.start_stage(
        "push",
        vec![("git_mq.candidate_sha".into(), candidate_sha.clone())],
    );
    let del_refs: Vec<String> = sub.iter().map(|i| i.ref_name.clone()).collect();
    match repo.atomic_push_and_cleanup(
        wt_path,
        remote,
        target_branch,
        base_sha,
        &candidate_sha,
        &del_refs,
        trusted_cfg.queue.sync_queue_refs(),
    ) {
        Ok(PushOutcome::Pushed) => {
            push_span.finish(true, Vec::new());
            let _ = update_state(paths, repo, target_branch, &candidate_sha, cfg.queue.batch_size, |state| {
                record_landed(
                    repo,
                    paths,
                    trusted_cfg,
                    target_branch,
                    batch_number,
                    sub,
                    &candidate_sha,
                    &applied_shas,
                    dag.total_secs,
                    state,
                );
                Ok(())
            });
            for it in sub {
                let _ = wt::on_item_settled(repo, paths, trusted_cfg, it, true, None, &candidate_sha);
            }
            let _ = paths.prune_local_blobs(DEFAULT_MAX_LOCAL_BLOB_SHAS);
            let _ = paths.prune_analysis_cache_candidates(
                crate::engine::lock::DEFAULT_MAX_ANALYSIS_CACHE_CANDIDATES,
            );
            *base_sha = candidate_sha;
            if let Some(handle) = spec_handle.take() {
                try_commit_speculative_slot_b(
                    handle,
                    repo,
                    paths,
                    remote,
                    target_branch,
                    trusted_cfg,
                    base_sha,
                    total_gate_secs,
                    total_gate_retries,
                    spec_landed_ids,
                    spec_verify_calls,
                );
            }
            BatchCheck::PassedAndLanded
        }
        Ok(PushOutcome::StaleLease(_)) => {
            // P0.3 invariant: target branch moved during gate execution, invalidating `verify_plan`
            // (`base_sha` and rebased `head_sha` both change). Abort this push attempt so the outer
            // drain loop fetches the new `base_sha`, rebases, and re-runs verification gates.
            crate::engine::ledger_io::record_main_stale_lease(paths);
            push_span.finish(false, vec![("git_mq.stale_lease".into(), "true".into())]);
            *stale_lease_hit = true;
            BatchCheck::Aborted
        }
        Err(e) => {
            push_span.finish(false, vec![("error".into(), e.to_string())]);
            fail_simple(QuarantineReason::Unknown, "push", e.to_string(), base_sha)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn settle_batch_outcome(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    queue_remote: Option<&str>,
    target_branch: &str,
    base_sha: &str,
    batch_number: u64,
    batch_items: &[QueueItem],
    outcome: &crate::core::bisect::BisectOutcome<QueueItem, BatchFailDetail>,
    verify_secs: f64,
    initial_verify_mode: &str,
    initial_barrier_class: BarrierClass,
    impact_secs: f64,
    total_gate_secs: f64,
    coalesce_slept_secs: f64,
    initial_targets_run: usize,
    total_gate_retries: usize,
    custom_metrics: BTreeMap<String, serde_json::Value>,
    total_quarantined: &mut Vec<String>,
) -> Result<()> {
    let zero_work_spin =
        outcome.verify_calls == 0 && outcome.landed.is_empty() && outcome.quarantined.is_empty();
    let mut dispatches = Vec::new();
    update_state(
        paths,
        repo,
        target_branch,
        base_sha,
        cfg.queue.batch_size,
        |state| {
            for (it, detail) in &outcome.quarantined {
                dispatches.push(quarantine_item(
                    repo,
                    paths,
                    cfg,
                    queue_remote,
                    state,
                    &it.id,
                    detail,
                )?);
                total_quarantined.push(it.id.clone());
            }
            for it in outcome.remaining.iter().chain(outcome.deferred.iter()) {
                if let Some(rec) = state.items.iter_mut().find(|x| x.id == it.id) {
                    if matches!(rec.state, ItemState::Testing) {
                        rec.state = ItemState::Queued;
                    }
                }
            }
            if !outcome.quarantined.is_empty() {
                state.consecutive_failures = state.consecutive_failures.saturating_add(1);
            } else if !outcome.landed.is_empty() {
                state.consecutive_failures = 0;
            }
            if zero_work_spin && state.batch_counter == batch_number {
                state.batch_counter = state.batch_counter.saturating_sub(1);
            } else {
                state.last_bisect_tree = Some(outcome.tree.clone());
            }
            state.active_batch = None;
            Ok(())
        },
    )?;

    for dispatch in &dispatches {
        dispatch_failure(repo, paths, cfg, dispatch, base_sha)?;
    }

    // P0.2 invariant: never emit fake `Batch` telemetry records for zero-work deferred spins.
    if zero_work_spin {
        return Ok(());
    }

    let conflicts = outcome
        .quarantined
        .iter()
        .filter(|(_, detail)| matches!(detail.reason, QuarantineReason::RebaseConflict))
        .count();
    crate::engine::metrics::record(
        &crate::engine::metrics::repo_metrics_path(&paths.root),
        &crate::engine::metrics::MetricsEvent::Batch {
            ts: now_unix(),
            repo: repo.repo_name(),
            batch_number,
            batch_size: batch_items.len(),
            landed: outcome.landed.len(),
            quarantined: outcome.quarantined.len(),
            conflicts,
            bisects: usize::from(outcome.verify_calls > 1),
            verify_secs,
            verify_mode: initial_verify_mode.to_string(),
            barrier_class: initial_barrier_class.as_str().to_string(),
            impact_secs,
            gate_secs: total_gate_secs,
            coalesce_secs: coalesce_slept_secs,
            targets_run: initial_targets_run,
            verify_calls: outcome.verify_calls,
            scope_quarantines: outcome.scope_quarantines,
            gate_retries: total_gate_retries,
            custom_metrics,
        },
    );
    Ok(())
}

fn resolve_worktree_path(opts: &DrainOptions, cfg: &MqConfig, paths: &MqPaths) -> PathBuf {
    opts.worktree
        .clone()
        .or_else(|| {
            if cfg.worktree.path.trim().is_empty() {
                None
            } else {
                Some(PathBuf::from(&cfg.worktree.path))
            }
        })
        .unwrap_or_else(|| paths.default_worktree.clone())
}

fn fail_simple(reason: QuarantineReason, gate: &str, summary: String, base_sha: &str) -> BatchCheck<BatchFailDetail> {
    BatchCheck::Failed(BatchFailDetail {
        reason,
        gate: gate.into(),
        exit_code: None,
        summary,
        tail: String::new(),
        log_path: String::new(),
        base_sha: base_sha.to_string(),
        failed_targets: Vec::new(),
        passed_targets: Vec::new(),
        conflicted_files: Vec::new(),
    })
}

fn parse_name_status_z(raw: &[u8]) -> (Vec<String>, Vec<ImpactFileChange>) {
    let mut paths = Vec::new();
    let mut changes = Vec::new();
    let mut iter = raw.split(|&b| b == 0);
    while let Some(st_bytes) = iter.next() {
        if st_bytes.is_empty() {
            continue;
        }
        let status = String::from_utf8_lossy(st_bytes).trim().to_string();
        let Some(p_bytes) = iter.next() else {
            break;
        };
        let path = String::from_utf8_lossy(p_bytes).to_string();
        if !path.is_empty() {
            paths.push(path.clone());
            changes.push(ImpactFileChange { status, path });
        }
    }
    (paths, changes)
}

fn item_changed_files(
    repo: &GitRepo,
    wt_path: &std::path::Path,
    target_base_sha: &str,
    item: &QueueItem,
) -> (Vec<String>, Vec<ImpactFileChange>) {
    let spec = match item.base_sha.as_deref() {
        Some(b) => format!("{b}..{}", item.sha),
        None => format!("{target_base_sha}...{}", item.sha),
    };
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(wt_path)
        .args([
            "-c",
            "core.quotePath=false",
            "diff",
            "--name-status",
            "--no-renames",
            "-z",
            &spec,
        ])
        .output();
    if let Ok(o) = out {
        if o.status.success() {
            return parse_name_status_z(&o.stdout);
        }
    }
    if let Some(ref b) = item.base_sha {
        if let Ok(p) = repo.changed_paths(wt_path, b, &item.sha) {
            return (p, Vec::new());
        }
    }
    (Vec::new(), Vec::new())
}

fn rank_barrier_class(c: BarrierClass) -> u8 {
    match c {
        BarrierClass::ErrorOrTimeout => 5,
        BarrierClass::MqBarrierTag => 4,
        BarrierClass::ModuleRef => 3,
        BarrierClass::Structural => 2,
        BarrierClass::Untracked => 1,
        BarrierClass::None => 0,
    }
}

/// Construct an immutable [`VerifyPlan`] bound to `(base_sha, head_sha, policy_digest)`.
/// Guarantees that empty scoped target unions automatically escalate to `Full` verification so
/// `runner.rs` can never skip a gate due to an empty scoped target list.
pub fn build_verify_plan(
    base_sha: &str,
    head_sha: &str,
    trusted_cfg: &MqConfig,
    sub: &[QueueItem],
    batch_impact_map: &HashMap<String, ItemImpact>,
) -> VerifyPlan {
    let policy_digest = trusted_cfg.verify_policy_digest();
    let Some(ref imp_cfg) = trusted_cfg.impact else {
        return VerifyPlan::new(
            base_sha,
            head_sha,
            policy_digest,
            VerifyPlanMode::Full {
                reason: FullVerifyReason::NoImpactConfig,
                universe: None,
            },
        );
    };
    let universe = NonEmptyTargets::try_new(imp_cfg.effective_universe());
    if sub.is_empty() {
        return VerifyPlan::new(
            base_sha,
            head_sha,
            policy_digest,
            VerifyPlanMode::Full {
                reason: FullVerifyReason::EmptyBatch,
                universe,
            },
        );
    }
    if batch_impact_map.is_empty() {
        return VerifyPlan::new(
            base_sha,
            head_sha,
            policy_digest,
            VerifyPlanMode::Full {
                reason: FullVerifyReason::MissingItemImpact,
                universe,
            },
        );
    }

    let mut worst_barrier: Option<BarrierClass> = None;
    let mut union: BTreeSet<String> = BTreeSet::new();
    for item in sub {
        let Some(imp) = batch_impact_map.get(&item.id) else {
            return VerifyPlan::new(
                base_sha,
                head_sha,
                policy_digest,
                VerifyPlanMode::Full {
                    reason: FullVerifyReason::MissingItemImpact,
                    universe,
                },
            );
        };
        if imp.mode == ImpactMode::Barrier {
            let cls = if imp.barrier_class == BarrierClass::None {
                BarrierClass::Structural
            } else {
                imp.barrier_class
            };
            if worst_barrier.is_none_or(|w| rank_barrier_class(cls) > rank_barrier_class(w)) {
                worst_barrier = Some(cls);
            }
        } else {
            for t in &imp.verify {
                let trimmed = t.trim();
                if !trimmed.is_empty() {
                    union.insert(trimmed.to_string());
                }
            }
        }
    }

    if let Some(cls) = worst_barrier {
        return VerifyPlan::new(
            base_sha,
            head_sha,
            policy_digest,
            VerifyPlanMode::Full {
                reason: FullVerifyReason::Barrier(cls),
                universe,
            },
        );
    }

    for t in &imp_cfg.always_verify {
        let trimmed = t.trim();
        if !trimmed.is_empty() {
            union.insert(trimmed.to_string());
        }
    }

    match NonEmptyTargets::try_new(union) {
        Some(targets) => VerifyPlan::new(
            base_sha,
            head_sha,
            policy_digest,
            VerifyPlanMode::Scoped { targets, universe },
        ),
        None => VerifyPlan::new(
            base_sha,
            head_sha,
            policy_digest,
            VerifyPlanMode::Full {
                reason: FullVerifyReason::EmptyScopedTargets,
                universe,
            },
        ),
    }
}

fn summarize_batch_impact(
    batch: &[QueueItem],
    impact_cfg: Option<&crate::engine::config::ImpactConfig>,
    batch_impact_map: &HashMap<String, ItemImpact>,
) -> (&'static str, BarrierClass, usize) {
    let dummy_cfg = MqConfig {
        impact: impact_cfg.cloned(),
        ..Default::default()
    };
    let plan = build_verify_plan("", "", &dummy_cfg, batch, batch_impact_map);
    match plan.mode() {
        VerifyPlanMode::Scoped { targets, .. } => ("scoped", BarrierClass::None, targets.len()),
        VerifyPlanMode::Full { reason, .. } => {
            if impact_cfg.is_none() {
                return ("full", BarrierClass::None, 0);
            }
            let cls = match reason {
                FullVerifyReason::Barrier(c) => *c,
                FullVerifyReason::MissingItemImpact => BarrierClass::ErrorOrTimeout,
                _ => BarrierClass::Structural,
            };
            ("full", cls, 0)
        }
    }
}

fn advise_split_by_impact(
    sub: &[QueueItem],
    fail: &BatchFailDetail,
    item_paths: &HashMap<String, Vec<String>>,
    impact_map: &HashMap<String, ItemImpact>,
    all_items: &[QueueItem],
    lease_ctx: &LeaseDepContext,
) -> BisectDecision<QueueItem, BatchFailDetail> {
    if sub.len() <= 1 || fail.failed_targets.is_empty() || impact_map.is_empty() {
        return BisectDecision::Default;
    }

    let resolver = DepResolver::new(all_items, lease_ctx);
    let failed_set: HashSet<&str> = fail.failed_targets.iter().map(String::as_str).collect();
    let mut suspects: HashSet<String> = HashSet::new();

    for item in sub {
        let Some(imp) = impact_map.get(&item.id) else {
            return BisectDecision::Default;
        };
        if imp.mode == ImpactMode::Barrier
            || imp.affected.iter().any(|t| failed_set.contains(t.as_str()))
            || imp.verify.iter().any(|t| failed_set.contains(t.as_str()))
        {
            suspects.insert(item.id.clone());
        }
    }

    // Expand suspects transitively across shared paths and canonical `--after` dependency chains.
    loop {
        let mut changed = false;
        let suspect_paths: HashSet<&str> = sub
            .iter()
            .filter(|i| suspects.contains(&i.id))
            .flat_map(|i| item_paths.get(&i.id).into_iter().flatten())
            .map(String::as_str)
            .collect();

        for item in sub {
            if suspects.contains(&item.id) {
                continue;
            }
            let shares_path = item_paths
                .get(&item.id)
                .is_some_and(|ps| ps.iter().any(|p| suspect_paths.contains(p.as_str())));
            let depends_on_suspect = item
                .after
                .iter()
                .any(|d| suspects.contains(resolver.canonical_token(d).as_str()));
            let suspect_depends_on_me = sub.iter().any(|other| {
                suspects.contains(&other.id)
                    && other
                        .after
                        .iter()
                        .any(|d| resolver.canonical_token(d) == item.id)
            });
            if shares_path || depends_on_suspect || suspect_depends_on_me {
                suspects.insert(item.id.clone());
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    let mut innocent = Vec::new();
    let mut culprit_list = Vec::new();
    for item in sub {
        if suspects.contains(&item.id) {
            culprit_list.push(item.clone());
        } else {
            innocent.push(item.clone());
        }
    }

    if innocent.is_empty() || culprit_list.is_empty() {
        return BisectDecision::Default;
    }

    if culprit_list.len() == 1 {
        let culprit = &culprit_list[0];
        if let (Some(c_imp), Some(c_paths)) = (impact_map.get(&culprit.id), item_paths.get(&culprit.id)) {
            let all_disjoint = innocent.iter().all(|inn| {
                match (impact_map.get(&inn.id), item_paths.get(&inn.id)) {
                    (Some(i_imp), Some(i_paths)) => are_independent(i_paths, i_imp, c_paths, c_imp),
                    _ => false,
                }
            });
            if all_disjoint {
                return BisectDecision::QuarantineAndTestRest {
                    quarantined: vec![(culprit.clone(), fail.clone())],
                    rest: innocent,
                };
            }
        }
    }

    BisectDecision::Split(innocent, culprit_list)
}

/// True when every `after` dependency of every item in `sub` is satisfied using the exact same
/// unified [`DepResolver`] rules as `select_batch_with_impact`.
fn deps_respected(
    sub: &[QueueItem],
    state: &QueueState,
    lease_ctx: &LeaseDepContext,
    quarantined_in_bisect: &HashSet<String>,
) -> bool {
    batch_deps_respected(sub, &state.items, lease_ctx, quarantined_in_bisect)
}

#[allow(clippy::too_many_arguments)]
fn quarantine_dep_issues(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    remote: Option<&str>,
    state: &mut QueueState,
    base_sha: &str,
    ids: &[String],
    reason: QuarantineReason,
    summary: &str,
    out: &mut Vec<String>,
    settled_out: &mut Vec<FailureDispatch>,
) -> Result<()> {
    for id in ids {
        let dispatch = quarantine_item(
            repo,
            paths,
            cfg,
            remote,
            state,
            id,
            &BatchFailDetail {
                reason,
                gate: "scheduler".into(),
                exit_code: None,
                summary: summary.into(),
                tail: String::new(),
                log_path: String::new(),
                base_sha: base_sha.to_string(),
                failed_targets: Vec::new(),
                passed_targets: Vec::new(),
                conflicted_files: Vec::new(),
            },
        )?;
        out.push(id.clone());
        settled_out.push(dispatch);
    }
    Ok(())
}

fn reconcile_queue_refs(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    state: &mut QueueState,
    prev_slow_items: &HashSet<String>,
) -> Result<()> {
    let prefix = cfg.queue.normalized_ref_prefix();
    let refs = repo.list_refs(&prefix)?;
    let live_ids: HashSet<String> = refs
        .iter()
        .map(|(ref_name, _)| ref_name.strip_prefix(&prefix).unwrap_or(ref_name).to_string())
        .collect();

    // Recover any items left stuck in `Testing` by a prior SIGKILL'd drain runner,
    // without clobbering an item currently owned by a live concurrent fast-lane runner.
    let fast_lane_alive = FastLaneLock::is_held(paths);
    let mut recovered = 0usize;
    for item in &mut state.items {
        if matches!(item.state, ItemState::Testing) && live_ids.contains(&item.id) {
            if fast_lane_alive && !prev_slow_items.contains(&item.id) {
                continue;
            }
            item.state = ItemState::Queued;
            recovered += 1;
        }
    }
    if recovered > 0 {
        crate::engine::ledger_io::record_crash_cleanup(paths, "recovered_stale_testing");
    }

    let known: HashSet<String> = state.items.iter().map(|i| i.id.clone()).collect();
    let ts = now_unix();

    for (ref_name, sha) in refs {
        let id = ref_name.strip_prefix(&prefix).unwrap_or(&ref_name).to_string();
        if !known.contains(&id) {
            let (sha, author) = super::queue::resolve_queue_object(repo, sha)?;
            state.items.push(QueueItem {
                id: id.clone(),
                slug: id.clone(),
                sha,
                branch: id,
                ref_name,
                priority: Priority::Normal,
                after: Vec::new(),
                submitted_at: ts,
                state: ItemState::Queued,
                landed_sha: None,
                finished_at: None,
                verify_secs: None,
                failure_summary: None,
                repro_cmd: None,
                submitted_by: None,
                session: None,
                base_sha: None,
                lease_id: None,
                task_id: None,
                title: None,
                impact: None,
                owner: None,
                owner_expires_at: None,
                owner_transfers: 0,
                group: None,
                origin_session: None,
                lease_generation: None,
                dispatch_until: None,
                replaced_by: None,
                author_family: author.author_family,
                author_model: author.author_model,
                traceparent: None,
            });
        }
    }
    Ok(())
}

/// Attempt a Bazel-disjoint fast-lane overtake while the main `DrainLock` is held by an in-flight
/// slow batch (`formal/tla/FastLaneOvertake.tla`).
fn try_fast_lane_overtake(
    repo: &GitRepo,
    paths: &MqPaths,
    opts: &DrainOptions,
) -> Result<Option<DrainReport>> {
    let Some(_fast_lock) = FastLaneLock::try_acquire(paths)? else {
        return Ok(None);
    };
    let (boot_cfg, _) =
        load_trusted_config(repo, None, opts.config_override.as_deref(), opts.verify_cmd.as_deref())?;
    let remote = effective_remote(repo, &boot_cfg, opts.local_only);
    let target_branch =
        repo.detect_target_branch(remote.as_deref(), &boot_cfg.queue.target_branch)?;

    let mut base_sha = match remote.as_deref() {
        Some(rem) => repo.fetch_queue_and_target(
            rem,
            &target_branch,
            &boot_cfg.queue.normalized_ref_prefix(),
            boot_cfg.queue.sync_queue_refs(),
        )?,
        None => repo.rev_parse(&format!("refs/heads/{target_branch}"))?,
    };
    let (cfg, _) = load_trusted_config(
        repo,
        Some(&base_sha),
        opts.config_override.as_deref(),
        opts.verify_cmd.as_deref(),
    )?;
    let Some(impact_cfg) = cfg.impact.as_ref() else {
        return Ok(None);
    };

    let snap = load_state(paths, repo, &target_branch, &base_sha, cfg.queue.batch_size);
    if snap.paused {
        return Ok(None);
    }
    let Some(active) = snap.active_batch.as_ref() else {
        return Ok(None);
    };
    if active.items.is_empty() {
        return Ok(None);
    }
    if impact_cfg.fast_lane_max_overtakes > 0
        && active.fast_lane_overtakes >= impact_cfg.fast_lane_max_overtakes
    {
        return Ok(None);
    }
    let in_flight_ids = active.items.clone();

    let wt_path = paths.fast_lane_worktree.clone();
    repo.prepare_warm_worktree(&wt_path, &base_sha, cfg.worktrees.backend)?;

    let mut pmap: HashMap<String, Vec<String>> = HashMap::new();
    let mut changes: Vec<ImpactChange> = Vec::new();
    for it in &snap.items {
        if in_flight_ids.contains(&it.id) || matches!(it.state, ItemState::Queued) {
            let (changed, file_changes) = item_changed_files(repo, &wt_path, &base_sha, it);
            pmap.insert(it.id.clone(), changed.clone());
            changes.push(ImpactChange {
                id: it.id.clone(),
                paths: changed,
                file_changes,
            });
        }
    }
    let imap = analyze_batch_changes(impact_cfg, &wt_path, &base_sha, &changes);
    let lease_ctx = wt::build_lease_dep_context_for_state(paths, &snap);
    let Some(cand_id) =
        select_fast_lane_overtake(&snap.items, &in_flight_ids, &lease_ctx, &imap, &pmap)
    else {
        return Ok(None);
    };

    let mut claimed: Option<QueueItem> = None;
    let mut batch_number = 0u64;
    update_state(paths, repo, &target_branch, &base_sha, cfg.queue.batch_size, |state| {
        if let Some(ref mut ab) = state.active_batch {
            if impact_cfg.fast_lane_max_overtakes > 0
                && ab.fast_lane_overtakes >= impact_cfg.fast_lane_max_overtakes
            {
                return Ok(());
            }
            ab.fast_lane_overtakes += 1;
        } else {
            return Ok(());
        }
        if let Some(it) = state.items.iter_mut().find(|i| i.id == cand_id) {
            if matches!(it.state, ItemState::Queued) {
                it.state = ItemState::Testing;
                state.batch_counter += 1;
                batch_number = state.batch_counter;
                claimed = Some(it.clone());
            }
        }
        Ok(())
    })?;
    let Some(cand) = claimed else {
        return Ok(None);
    };

    let allow_push = cfg.queue.push_policy != "approve" || opts.push;
    let queue_remote = effective_queue_remote(repo, &cfg, opts.local_only);
    let mut quarantined_in_fast: HashSet<String> = HashSet::new();
    let mut total_gate_secs = 0.0f64;
    let mut total_gate_retries = 0usize;
    let mut batch_custom_metrics: BTreeMap<String, serde_json::Value> = Default::default();
    let mut pending_approval = false;
    let mut stale_lease_hit = false;
    let mut cached_exec: Option<(String, MqConfig, Box<dyn GateExecutor>)> = None;
    let mut spec_landed_ids = Vec::new();
    let mut spec_verify_calls = 0usize;
    let fast_tracer = BatchTracer::start(
        &paths.logs_dir,
        batch_number,
        repo.repo_name(),
        cand.traceparent.as_slice(),
    );
    let started = std::time::Instant::now();

    let res = verify_and_land_sub_batch(
        repo,
        paths,
        opts,
        &wt_path,
        remote.as_deref(),
        &target_branch,
        batch_number,
        allow_push,
        false,
        &cfg,
        &imap,
        std::slice::from_ref(&cand),
        &mut base_sha,
        &mut quarantined_in_fast,
        &mut total_gate_secs,
        &mut total_gate_retries,
        &mut batch_custom_metrics,
        &mut pending_approval,
        &mut stale_lease_hit,
        &mut cached_exec,
        &mut spec_landed_ids,
        &mut spec_verify_calls,
        &fast_tracer,
    );

    let elapsed = started.elapsed().as_secs_f64();
    let mut landed = Vec::new();
    let mut quarantined = Vec::new();
    let mut dispatch = None;
    let landed_sha = base_sha.clone();
    let verify_calls = usize::from(!matches!(res, BatchCheck::Deferred));

    update_state(
        paths,
        repo,
        &target_branch,
        &landed_sha,
        cfg.queue.batch_size,
        |state| {
            match &res {
                BatchCheck::PassedAndLanded => {
                    landed.push(cand.id.clone());
                }
                BatchCheck::Failed(detail) => {
                    if let Some(it) = state.items.iter_mut().find(|i| i.id == cand.id) {
                        it.verify_secs = Some(elapsed);
                    }
                    dispatch = Some(quarantine_item(
                        repo,
                        paths,
                        &cfg,
                        queue_remote.as_deref(),
                        state,
                        &cand.id,
                        detail,
                    )?);
                    quarantined.push(cand.id.clone());
                }
                BatchCheck::Deferred | BatchCheck::Aborted => {
                    if let Some(it) = state.items.iter_mut().find(|i| i.id == cand.id) {
                        if matches!(it.state, ItemState::Testing) {
                            it.state = ItemState::Queued;
                        }
                    }
                }
            }
            Ok(())
        },
    )?;

    if let Some(dispatch) = dispatch {
        dispatch_failure(repo, paths, &cfg, &dispatch, &landed_sha)?;
    }
    fast_tracer.finish(quarantined.is_empty(), Vec::new());

    if verify_calls > 0 {
        let (vmode, bclass, trun) =
            summarize_batch_impact(std::slice::from_ref(&cand), cfg.impact.as_ref(), &imap);
        crate::engine::metrics::record(
            &crate::engine::metrics::repo_metrics_path(&paths.root),
            &crate::engine::metrics::MetricsEvent::Batch {
                ts: now_unix(),
                repo: repo.repo_name(),
                batch_number,
                batch_size: 1,
                landed: landed.len(),
                quarantined: quarantined.len(),
                conflicts: usize::from(matches!(
                    res,
                    BatchCheck::Failed(ref d) if d.reason == QuarantineReason::RebaseConflict
                )),
                bisects: 0,
                verify_secs: elapsed,
                verify_mode: vmode.to_string(),
                barrier_class: bclass.as_str().to_string(),
                impact_secs: 0.0,
                gate_secs: total_gate_secs,
                coalesce_secs: 0.0,
                targets_run: trun,
                verify_calls,
                scope_quarantines: 0,
                gate_retries: total_gate_retries,
                custom_metrics: batch_custom_metrics,
            },
        );
    }

    Ok(Some(DrainReport {
        target_branch,
        target_sha: landed_sha,
        batch_number,
        landed,
        quarantined,
        verify_calls,
        paused: false,
        pending_approval,
        next_action: "fast-lane overtake completed".into(),
    }))
}

/// Remove oldest regular files in `logs_dir` whenever file count exceeds `max_logs` (`0` disables pruning).
pub fn prune_old_logs(logs_dir: &std::path::Path, max_logs: usize) -> usize {
    if max_logs == 0 {
        return 0;
    }
    let Ok(entries) = std::fs::read_dir(logs_dir) else {
        return 0;
    };
    let mut files: Vec<(std::time::SystemTime, PathBuf)> = entries
        .flatten()
        .filter_map(|e| {
            let p = e.path();
            let meta = e.metadata().ok()?;
            if !meta.is_file() {
                return None;
            }
            let modified = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
            Some((modified, p))
        })
        .collect();
    if files.len() <= max_logs {
        return 0;
    }
    files.sort_by_key(|a| std::cmp::Reverse(a.0));
    let mut removed = 0usize;
    for (_, path) in files.into_iter().skip(max_logs) {
        if std::fs::remove_file(path).is_ok() {
            removed += 1;
        }
    }
    removed
}

struct SpecResult {
    base_sha: String,
    spec_sha: String,
    applied_shas: HashMap<String, String>,
    verify_plan: VerifyPlan,
    items: Vec<QueueItem>,
    dag_secs: f64,
    gate_retries: usize,
    passed: bool,
}

struct SpecSlotHandle {
    cancel: Arc<AtomicBool>,
    started: Arc<AtomicBool>,
    join: Option<JoinHandle<Option<SpecResult>>>,
}

impl SpecSlotHandle {
    fn join_result(mut self) -> Option<SpecResult> {
        self.join.take().and_then(|h| h.join().ok().flatten())
    }
}

impl Drop for SpecSlotHandle {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Release);
        if let Some(h) = self.join.take() {
            let _ = h.join();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_speculative_slot_b(
    repo: GitRepo,
    paths: MqPaths,
    opts: DrainOptions,
    target_branch: String,
    parent_batch_number: u64,
    candidate_sha: String,
    slot_a_ids: HashSet<String>,
    default_batch_size: usize,
) -> SpecSlotHandle {
    let cancel = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicBool::new(false));
    let cancel_bg = Arc::clone(&cancel);
    let started_bg = Arc::clone(&started);

    let join = std::thread::spawn(move || -> Option<SpecResult> {
        let mut selected: Vec<QueueItem> = Vec::new();
        let mut watcher = crate::engine::dir_watch::DirWatcher::new_dirs(&[&paths.ledger_log, &paths.root]).ok();
        let max_wait = Duration::from_millis(500);
        let poll_fallback = Duration::from_millis(50);
        while !cancel_bg.load(Ordering::Acquire) {
            if let Some(ref mut w) = watcher {
                w.drain_pending();
            }
            let mut state = load_state(&paths, &repo, &target_branch, &candidate_sha, default_batch_size);
            if state.paused {
                return None;
            }
            // Project a virtual post-Slot-A queue state where Slot A's items have landed.
            for it in &mut state.items {
                if slot_a_ids.contains(&it.id) {
                    it.state = ItemState::Landed;
                }
            }
            let lease_ctx = wt::build_lease_dep_context_for_state(&paths, &state);
            let eff_batch = opts.batch_size.unwrap_or(state.effective_batch_size).max(1);
            let plan = select_batch_with_leases(&state.items, eff_batch, &lease_ctx);
            let candidates: Vec<QueueItem> = plan
                .batch
                .into_iter()
                .filter(|id| !slot_a_ids.contains(id))
                .filter_map(|id| {
                    state
                        .items
                        .iter()
                        .find(|it| it.id == id && matches!(it.state, ItemState::Queued))
                        .cloned()
                })
                .collect();
            if !candidates.is_empty() {
                selected = candidates;
                break;
            }
            if cancel_bg.load(Ordering::Acquire) {
                break;
            }
            match watcher {
                Some(ref mut w) => {
                    w.wait_or_poll(max_wait, poll_fallback);
                }
                None => std::thread::sleep(poll_fallback),
            }
        }

        if selected.is_empty() || cancel_bg.load(Ordering::Acquire) {
            return None;
        }
        started_bg.store(true, Ordering::Release);

        let (spec_cfg, _) = load_trusted_config(
            &repo,
            Some(&candidate_sha),
            opts.config_override.as_deref(),
            opts.verify_cmd.as_deref(),
        )
        .ok()?;
        if !spec_cfg.queue.speculative_pipeline {
            return None;
        }
        let executor = build_executor(&spec_cfg.executor).ok()?;
        let spec_wt = &paths.speculative_worktree;
        if repo
            .prepare_warm_worktree(spec_wt, &candidate_sha, spec_cfg.worktrees.backend)
            .is_err()
        {
            return None;
        }

        let mut spec_sha = candidate_sha.clone();
        let mut spec_applied_shas: HashMap<String, String> = HashMap::new();
        for item in &selected {
            if cancel_bg.load(Ordering::Acquire) {
                return None;
            }
            match repo.apply_item(spec_wt, &item.sha, item.base_sha.as_deref(), &spec_cfg.queue.strategy) {
                Ok(ApplyResult::Applied { head_sha, .. }) => {
                    spec_applied_shas.insert(item.id.clone(), head_sha.clone());
                    spec_sha = head_sha;
                }
                _ => return None,
            }
        }
        if cancel_bg.load(Ordering::Acquire) {
            return None;
        }

        let mut spec_impact_map: HashMap<String, ItemImpact> = HashMap::new();
        if let Some(ref impact_cfg) = spec_cfg.impact {
            let changes: Vec<ImpactChange> = selected
                .iter()
                .map(|it| {
                    let (paths_changed, file_changes) =
                        item_changed_files(&repo, spec_wt, &candidate_sha, it);
                    ImpactChange {
                        id: it.id.clone(),
                        paths: paths_changed,
                        file_changes,
                    }
                })
                .collect();
            if !changes.is_empty() {
                spec_impact_map =
                    analyze_batch_changes(impact_cfg, spec_wt, &candidate_sha, &changes);
            }
        }
        if cancel_bg.load(Ordering::Acquire) {
            return None;
        }

        let changed = repo.changed_paths(spec_wt, &candidate_sha, &spec_sha).unwrap_or_default();
        let verify_plan =
            build_verify_plan(&candidate_sha, &spec_sha, &spec_cfg, &selected, &spec_impact_map);
        let spec_batch_num = parent_batch_number.saturating_add(1);
        let spec_current_log = paths.logs_dir.join("speculative.log");
        let spec_ac_base_dir = paths.analysis_cache_base_dir_for(&target_branch);
        let spec_ac_local_dir = paths.analysis_cache_local_dir(&spec_sha);
        let dag = run_gates(
            &spec_cfg.gates,
            spec_wt,
            &paths.logs_dir,
            &spec_current_log,
            &GateRunContext {
                author: (&selected[0]).into(),
                batch_number: spec_batch_num,
                changed_paths: &changed,
                verify_plan: Some(&verify_plan),
                verify_mode: verify_plan.verify_mode_str(),
                scoped_targets: verify_plan.scoped_targets().map(|t| t.as_slice()),
                target_tags: None,
                full_targets: verify_plan.universe_targets(),
                base_sha: Some(&candidate_sha),
                candidate_sha: Some(&spec_sha),
                snapshot_dir: Some(&paths.snapshots_dir),
                local_blob_dir: Some(&paths.local_blob_dir),
                analysis_cache_base_dir: Some(&spec_ac_base_dir),
                analysis_cache_local_dir: Some(&spec_ac_local_dir),
                trust_tier: TrustTier::Speculative,
                cancel: Some(&cancel_bg),
                otel_tracer: None,
            },
            executor.as_ref(),
        )
        .ok()?;

        let gate_retries = dag
            .results
            .iter()
            .map(|r| r.attempts.saturating_sub(1) as usize)
            .sum();
        Some(SpecResult {
            base_sha: candidate_sha,
            spec_sha,
            applied_shas: spec_applied_shas,
            verify_plan,
            items: selected,
            dag_secs: dag.total_secs,
            gate_retries,
            passed: dag.passed() && !cancel_bg.load(Ordering::Acquire),
        })
    });

    SpecSlotHandle {
        cancel,
        started,
        join: Some(join),
    }
}

#[allow(clippy::too_many_arguments)]
fn try_commit_speculative_slot_b(
    handle: SpecSlotHandle,
    repo: &GitRepo,
    paths: &MqPaths,
    remote: Option<&str>,
    target_branch: &str,
    trusted_cfg: &MqConfig,
    base_sha: &mut String,
    total_gate_secs: &mut f64,
    total_gate_retries: &mut usize,
    spec_landed_ids: &mut Vec<String>,
    spec_verify_calls: &mut usize,
) {
    if !handle.started.load(Ordering::Acquire) {
        // Slot B never found a second batch while Slot A was running; cancel & drop immediately.
        drop(handle);
        return;
    }
    let Some(res) = handle.join_result() else {
        return;
    };
    *spec_verify_calls += 1;
    if !res.passed || res.base_sha != *base_sha || res.items.is_empty() {
        return;
    }
    let Ok((spec_trusted_cfg, _)) = load_trusted_config(repo, Some(base_sha), None, None) else {
        return;
    };
    if res
        .verify_plan
        .ensure_valid_for(base_sha, &res.spec_sha, &spec_trusted_cfg.verify_policy_digest())
        .is_err()
    {
        return;
    }

    // Re-verify live queue state: every item must still be Queued with the exact same SHA
    // (`SpeculativePipeline.tla`: NoCancelledItemLanded + ExactBaseMatch).
    let live = load_state(paths, repo, target_branch, base_sha, trusted_cfg.queue.batch_size);
    if live.paused {
        return;
    }
    let all_still_queued_unchanged = res.items.iter().all(|spec_it| {
        live.items.iter().any(|cur| {
            cur.id == spec_it.id
                && cur.sha == spec_it.sha
                && matches!(cur.state, ItemState::Queued)
        })
    });
    if !all_still_queued_unchanged {
        return;
    }

    let del_refs: Vec<String> = res.items.iter().map(|i| i.ref_name.clone()).collect();
    if let Ok(PushOutcome::Pushed) = repo.atomic_push_and_cleanup(
        &paths.speculative_worktree,
        remote,
        target_branch,
        base_sha,
        &res.spec_sha,
        &del_refs,
        trusted_cfg.queue.sync_queue_refs(),
    ) {
        let mut landed_batch_num = 0u64;
        let _ = update_state(
            paths,
            repo,
            target_branch,
            &res.spec_sha,
            trusted_cfg.queue.batch_size,
            |state| {
                state.batch_counter += 1;
                landed_batch_num = state.batch_counter;
                record_landed(
                    repo,
                    paths,
                    trusted_cfg,
                    target_branch,
                    landed_batch_num,
                    &res.items,
                    &res.spec_sha,
                    &res.applied_shas,
                    res.dag_secs,
                    state,
                );
                Ok(())
            },
        );
        for it in &res.items {
            let _ = wt::on_item_settled(repo, paths, trusted_cfg, it, true, None, &res.spec_sha);
            spec_landed_ids.push(it.id.clone());
        }
        let _ = paths.prune_local_blobs(DEFAULT_MAX_LOCAL_BLOB_SHAS);
        *base_sha = res.spec_sha;
        *total_gate_secs += res.dag_secs;
        *total_gate_retries += res.gate_retries;
    }
}

#[cfg(test)]
mod tests {
    use super::prune_old_logs;

    #[test]
    fn prune_old_logs_caps_file_count() {
        let tmp = tempfile::tempdir().unwrap();
        for i in 0..5 {
            std::fs::write(tmp.path().join(format!("batch-{i}.log")), "ok\n").unwrap();
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let removed = prune_old_logs(tmp.path(), 2);
        assert_eq!(removed, 3);
        let remaining: usize = std::fs::read_dir(tmp.path()).unwrap().count();
        assert_eq!(remaining, 2);
    }
}
