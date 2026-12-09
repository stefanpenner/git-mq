use anyhow::{anyhow, bail, Context, Result};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::core::failure::{
    FailureReport, CARD_KIND_ABANDONED_WORKTREE, CARD_KIND_QUARANTINED,
};
use crate::core::state::{EventRecord, ItemState, Priority, QuarantineReason, QueueItem, QueueState};
use crate::engine::config::{load_trusted_config, load_trusted_target_config, MqConfig};
use crate::engine::drain::{
    drain_once, effective_queue_remote, effective_remote, BatchFailDetail, DrainOptions,
};
use crate::engine::git::{GitRepo, PreflightResult, RebaseOutcome};
use crate::engine::lock::{write_atomic, DrainLock, MqPaths, StateLock};
use crate::engine::wt;

pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Options for `git mq submit`.
#[derive(Debug, Clone)]
pub struct SubmitOptions {
    pub branch: Option<String>,
    pub name: Option<String>,
    pub priority: Priority,
    pub after: Vec<String>,
    pub replaces: Option<String>,
    pub owner: Option<String>,
    pub session: Option<String>,
    pub local_only: bool,
    pub allow_dirty: bool,
    pub no_preflight: bool,
    pub register_watcher_pid: Option<u32>,
}

/// Structured error returned when `git mq submit` rejects a conflicting branch during preflight.
#[derive(Debug, Clone, thiserror::Error, serde::Serialize)]
#[error(
    "preflight merge conflict against {target_branch} in {}: {next_action}",
    conflicted_files.join(", ")
)]
pub struct PreflightConflictError {
    pub target_branch: String,
    pub target_sha: String,
    pub conflicted_files: Vec<String>,
    pub next_action: String,
}

/// Advisory warning when a submitted commit edits files also touched by an in-flight item.
#[derive(Debug, Clone, serde::Serialize)]
pub struct OverlapWarning {
    pub item_id: String,
    pub state: String,
    pub files: Vec<String>,
}

/// Check if `item` edits any files touched by other active `Queued` or `Testing` items.
pub fn detect_inflight_overlaps(
    repo: &GitRepo,
    paths: &MqPaths,
    target_branch: &str,
    batch_size: usize,
    item: &QueueItem,
) -> Vec<OverlapWarning> {
    use std::collections::BTreeSet;

    let state = load_state(paths, repo, target_branch, "", batch_size);
    let my_base = item
        .base_sha
        .as_deref()
        .filter(|s| !s.is_empty())
        .or_else(|| (!state.target_sha.is_empty()).then_some(state.target_sha.as_str()));
    let my_files: BTreeSet<String> = repo
        .changed_files_between(my_base, &item.sha)
        .into_iter()
        .collect();
    if my_files.is_empty() {
        return Vec::new();
    }

    let mut warnings = Vec::new();
    for other in &state.items {
        if other.id == item.id || item.after.contains(&other.id) {
            continue;
        }
        let state_label = match other.state {
            ItemState::Queued => "queued",
            ItemState::Testing => "testing",
            _ => continue,
        };
        let other_base = other
            .base_sha
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| (!state.target_sha.is_empty()).then_some(state.target_sha.as_str()));
        let shared: Vec<String> = repo
            .changed_files_between(other_base, &other.sha)
            .into_iter()
            .filter(|f| my_files.contains(f))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if !shared.is_empty() {
            warnings.push(OverlapWarning {
                item_id: other.id.clone(),
                state: state_label.into(),
                files: shared,
            });
        }
    }
    warnings
}

/// Active or expired lease stored as a commit under `refs/mq/claimed/<id>`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ClaimLease {
    pub item_id: String,
    pub owner: String,
    pub claimed_at: u64,
    pub expires_at: u64,
    #[serde(default)]
    pub lease_sha: String,
}

/// Structured outcome of `git mq claim`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ClaimReport {
    pub status: String,
    pub lease: Option<ClaimLease>,
    pub failure: Option<FailureReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    pub next_action: String,
}

/// Read the current lease on `item_id`, if any (syncing remote claimed refs first).
pub fn read_claim(
    repo: &GitRepo,
    cfg: &MqConfig,
    remote: Option<&str>,
    item_id: &str,
) -> Option<ClaimLease> {
    let ref_name = format!("{}{item_id}", cfg.queue.normalized_claimed_prefix());
    if let Some(rem) = remote {
        repo.fetch_ref_prefix(rem, &cfg.queue.normalized_claimed_prefix());
    }
    let (sha, body) = repo.read_lease_ref(&ref_name)?;
    let mut lease: ClaimLease = serde_json::from_str(&body).ok()?;
    lease.lease_sha = sha;
    Some(lease)
}

/// True when `item_id` currently has an unexpired active claim.
pub fn has_active_claim(
    repo: &GitRepo,
    cfg: &MqConfig,
    remote: Option<&str>,
    item_id: &str,
    now: u64,
) -> bool {
    read_claim(repo, cfg, remote, item_id)
        .map(|l| l.expires_at > now)
        .unwrap_or(false)
}

/// Atomically claim one quarantined failure or abandoned worktree (specific `id` or oldest unclaimed `--next`).
/// Mirrors `formal/tla/ClaimLease.tla`: CAS create on fresh, CAS steal on expired TTL.
pub fn claim_failure(
    repo: &GitRepo,
    paths: &MqPaths,
    id: Option<&str>,
    owner: &str,
    session: Option<&str>,
    ttl_secs: u64,
    local_only: bool,
) -> Result<ClaimReport> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let remote = effective_queue_remote(repo, &cfg, local_only);
    let claimed_prefix = cfg.queue.normalized_claimed_prefix();
    if let Some(rem) = remote.as_deref() {
        repo.fetch_ref_prefix(rem, &claimed_prefix);
    }

    let failures = load_failures(paths)?;
    let candidates: Vec<FailureReport> = match id {
        Some(target) => failures
            .into_iter()
            .filter(|f| wt::matches_card_or_lease(&f.item_id, f.lease_id.as_deref(), target))
            .collect(),
        None => failures,
    };
    if candidates.is_empty() {
        return Ok(ClaimReport {
            status: "none_available".into(),
            lease: None,
            failure: None,
            worktree_path: None,
            next_action: "No quarantined failures or abandoned worktrees available to claim.".into(),
        });
    }

    let now = now_unix();
    let ttl = ttl_secs.max(1);
    let mut last_owner: Option<ClaimLease> = None;

    for fail in candidates {
        let ref_name = format!("{claimed_prefix}{}", fail.item_id);
        let existing = repo.read_lease_ref(&ref_name).and_then(|(sha, body)| {
            serde_json::from_str::<ClaimLease>(&body).ok().map(|mut l| {
                l.lease_sha = sha;
                l
            })
        });

        let expected_old = match existing {
            Some(ref cur) if cur.expires_at > now => {
                last_owner = Some(cur.clone());
                continue;
            }
            Some(ref expired) => Some(expired.lease_sha.as_str()),
            None => None,
        };

        let mut lease = ClaimLease {
            item_id: fail.item_id.clone(),
            owner: owner.to_string(),
            claimed_at: now,
            expires_at: now.saturating_add(ttl),
            lease_sha: String::new(),
        };
        let payload = serde_json::to_string(&lease)?;
        let commit_sha = repo.create_lease_commit(&payload)?;
        if repo.cas_update_ref(remote.as_deref(), &ref_name, &commit_sha, expected_old)? {
            lease.lease_sha = commit_sha;
            let is_abandoned_wt = fail.kind == CARD_KIND_ABANDONED_WORKTREE;
            if let Some(ref lease_name) = fail.lease_id {
                let _ = wt::on_lease_claimed(
                    paths,
                    lease_name,
                    owner,
                    session,
                    ttl,
                    is_abandoned_wt,
                );
            }
            let _ = append_event(
                paths,
                &EventRecord {
                    ts: now,
                    kind: "claimed".into(),
                    item_id: Some(fail.item_id.clone()),
                    batch_number: None,
                    sha: Some(fail.sha.clone()),
                    duration_secs: None,
                    detail: Some(format!("owner={owner} ttl={ttl}s kind={}", fail.kind)),
                },
            );
            let worktree_path = fail.worktree_path.clone();
            let next_action = if is_abandoned_wt {
                let wt_str = worktree_path.as_deref().unwrap_or("<worktree>");
                let br = fail.branch.as_deref().unwrap_or("HEAD");
                format!(
                    "Resume work in {wt_str} (branch {br}) and run `git mq submit` when ready."
                )
            } else if let Some(ref wt_str) = worktree_path {
                format!(
                    "Resume in {wt_str}, fix failing gate '{}', and run `git mq submit`.",
                    fail.gate
                )
            } else {
                format!(
                    "{} Then run `git mq submit --replaces {} --name {}`.",
                    fail.retry_command, fail.item_id, fail.slug
                )
            };
            return Ok(ClaimReport {
                status: "claimed".into(),
                lease: Some(lease),
                failure: Some(fail),
                worktree_path,
                next_action,
            });
        }
        // Lost the CAS race to another concurrent fixer; refresh and continue.
        if let Some(rem) = remote.as_deref() {
            repo.fetch_ref_prefix(rem, &claimed_prefix);
        }
        if let Some((sha, body)) = repo.read_lease_ref(&ref_name) {
            if let Ok(mut cur) = serde_json::from_str::<ClaimLease>(&body) {
                cur.lease_sha = sha;
                last_owner = Some(cur);
            }
        }
    }

    if let Some(cur) = last_owner {
        Ok(ClaimReport {
            status: "already_claimed".into(),
            lease: Some(cur.clone()),
            failure: None,
            worktree_path: None,
            next_action: format!(
                "Item '{}' is actively claimed by '{}' until unix {}. Pick another task.",
                cur.item_id, cur.owner, cur.expires_at
            ),
        })
    } else {
        Ok(ClaimReport {
            status: "none_available".into(),
            lease: None,
            failure: None,
            worktree_path: None,
            next_action: "No unclaimed failures remain.".into(),
        })
    }
}

/// Load `state.json` from `<git-common-dir>/mq/state.json` or initialize a clean default.
pub fn load_state(
    paths: &MqPaths,
    repo: &GitRepo,
    target_branch: &str,
    target_sha: &str,
    default_batch_size: usize,
) -> QueueState {
    if let Ok(raw) = fs::read_to_string(&paths.state_file) {
        if let Ok(mut s) = serde_json::from_str::<QueueState>(&raw) {
            s.repo_name = repo.repo_name();
            if !target_branch.is_empty() {
                s.target_branch = target_branch.to_string();
            }
            if !target_sha.is_empty()
                && (s.target_sha.is_empty()
                    || s.target_sha == target_sha
                    || !repo.is_ancestor(target_sha, &s.target_sha))
            {
                s.target_sha = target_sha.to_string();
            }
            s.paused = paths.is_paused();
            return s;
        }
    }
    QueueState {
        repo_name: repo.repo_name(),
        target_branch: target_branch.to_string(),
        target_sha: target_sha.to_string(),
        paused: paths.is_paused(),
        daemon_pid: None,
        batch_counter: 0,
        consecutive_failures: 0,
        effective_batch_size: default_batch_size.max(1),
        updated_at: now_unix(),
        active_batch: None,
        last_bisect_tree: None,
        lifetime_quarantined: 0,
        lifetime_conflicts: 0,
        lifetime_gate_failures: 0,
        items: Vec::new(),
    }
}

/// Atomically persist `state.json`.
pub fn save_state(paths: &MqPaths, state: &QueueState) -> Result<()> {
    paths.ensure_dirs()?;
    let bytes = serde_json::to_vec_pretty(state)?;
    write_atomic(&paths.state_file, &bytes)
}

/// Perform an atomic, `StateLock`-serialized read-modify-write on `state.json`.
/// Never blocks on `DrainLock`; always syncs canonical `repo_name` and `paused` sentinel.
pub fn update_state<F, R>(
    paths: &MqPaths,
    repo: &GitRepo,
    target_branch: &str,
    target_sha: &str,
    default_batch_size: usize,
    mutate: F,
) -> Result<R>
where
    F: FnOnce(&mut QueueState) -> Result<R>,
{
    let _state_lock = StateLock::acquire_blocking(paths)?;
    let mut state = load_state(paths, repo, target_branch, target_sha, default_batch_size);
    let result = mutate(&mut state)?;
    state.prune_cancelled_items(|id| crate::engine::fixer::active_watcher_pid(&paths.root, id).is_some());
    state.repo_name = repo.repo_name();
    state.paused = paths.is_paused();
    state.updated_at = now_unix();
    save_state(paths, &state)?;
    Ok(result)
}

/// Atomically toggle the queue paused sentinel and sync `state.json` under `StateLock`.
pub fn set_queue_paused(repo: &GitRepo, paths: &MqPaths, paused: bool) -> Result<QueueState> {
    let _state_lock = StateLock::acquire_blocking(paths)?;
    paths.set_paused(paused)?;
    let mut state = load_state(paths, repo, "", "", 4);
    state.prune_cancelled_items(|id| crate::engine::fixer::active_watcher_pid(&paths.root, id).is_some());
    state.paused = paused;
    state.repo_name = repo.repo_name();
    state.updated_at = now_unix();
    save_state(paths, &state)?;
    Ok(state)
}

/// Append a structured JSONL event to `events.jsonl`.
pub fn append_event(paths: &MqPaths, event: &EventRecord) -> Result<()> {
    paths.ensure_dirs()?;
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.events_file)?;
    writeln!(f, "{}", serde_json::to_string(event)?)?;
    Ok(())
}

/// Read all persisted `<=2 KB` `FailureReport` cards, newest first.
pub fn load_failures(paths: &MqPaths) -> Result<Vec<FailureReport>> {
    let mut out = Vec::new();
    if !paths.failures_dir.exists() {
        return Ok(out);
    }
    for entry in fs::read_dir(&paths.failures_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        if let Ok(raw) = fs::read_to_string(&path) {
            if let Ok(rep) = serde_json::from_str::<FailureReport>(&raw) {
                out.push(rep);
            }
        }
    }
    out.sort_by_key(|a| std::cmp::Reverse(a.timestamp));
    Ok(out)
}

/// Execute a configured shell hook (`pre_submit`, `post_land`, or `on_fail`).
pub fn run_hook(cmd: &str, cwd: &Path, env_key: &str, env_val: &str) -> Result<()> {
    run_hook_envs(cmd, cwd, &[(env_key, env_val)])
}

/// Execute a configured shell hook with multiple environment variables.
pub fn run_hook_envs(cmd: &str, cwd: &Path, envs: &[(&str, &str)]) -> Result<()> {
    let mut command = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.args(["/C", cmd]);
        c
    } else {
        let mut c = Command::new("sh");
        c.args(["-c", cmd]);
        c
    };
    command.current_dir(cwd);
    for (k, v) in envs {
        command.env(k, v);
    }
    let status = command.status()?;
    if !status.success() {
        bail!("hook '{cmd}' failed with status {status}");
    }
    Ok(())
}

/// Structured result of `git mq sync`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct SyncReport {
    pub status: String,
    pub target_branch: String,
    pub target_sha: String,
    pub head_sha: String,
    pub behind_before: usize,
    pub conflicted_files: Vec<String>,
    pub next_action: String,
}

/// Resolve the newest known target SHA (preferring fetched remote tracking ref).
pub fn latest_target_sha(repo: &GitRepo, remote: Option<&str>, target_branch: &str) -> String {
    if let Some(rem) = remote {
        if let Some(sha) = repo.rev_parse_opt(&format!("refs/remotes/{rem}/{target_branch}")) {
            return sha;
        }
    }
    repo.rev_parse_opt(&format!("refs/heads/{target_branch}"))
        .unwrap_or_default()
}

/// Rebase the current clean worktree onto the latest target branch tip (or dynamic parent base
/// for managed leased worktrees created via `git mq wt`).
pub fn sync_worktree(repo: &GitRepo, local_only: bool) -> Result<SyncReport> {
    let (boot_cfg, _, remote, target_branch) = load_trusted_target_config(repo, local_only)?;
    if !repo.is_worktree_clean()? {
        bail!("working tree has uncommitted changes (commit or stash before running `git mq sync`)");
    }
    if let Some(ref rem) = remote {
        let _ = repo.fetch_queue_and_target(
            rem,
            &target_branch,
            &boot_cfg.queue.normalized_ref_prefix(),
            boot_cfg.queue.sync_queue_refs(),
        );
    }
    let (cfg, _, remote, target_branch) = load_trusted_target_config(repo, local_only)?;
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    if target_sha.is_empty() {
        bail!("cannot resolve target branch '{target_branch}'");
    }

    // If inside a managed leased worktree, restack via `--onto` dynamic named deps + renew TTL.
    let paths = MqPaths::from_common_dir(repo.common_dir());
    if let Some(lease) = wt::find_lease_by_worktree(&paths, repo.root()) {
        return wt::sync_leased_worktree(repo, &paths, &cfg, &lease, &target_branch, &target_sha);
    }

    let behind_before = repo.commits_behind(&target_sha);
    let current_head = repo.rev_parse("HEAD")?;
    if behind_before == 0 {
        return Ok(SyncReport {
            status: "up_to_date".into(),
            target_branch,
            target_sha,
            head_sha: current_head,
            behind_before: 0,
            conflicted_files: Vec::new(),
            next_action: "Worktree is up to date with target.".into(),
        });
    }

    match repo.rebase_onto(&target_sha)? {
        RebaseOutcome::Synced { head_sha } => Ok(SyncReport {
            status: "synced".into(),
            target_branch,
            target_sha,
            head_sha,
            behind_before,
            conflicted_files: Vec::new(),
            next_action: "Worktree rebased cleanly onto target.".into(),
        }),
        RebaseOutcome::Conflict { files, stderr } => {
            let short = &target_sha[..8.min(target_sha.len())];
            let next_action = format!(
                "Rebase conflict ({}). Run `git rebase {short}` and resolve manually.",
                stderr.lines().next().unwrap_or("conflict")
            );
            Ok(SyncReport {
                status: "conflict".into(),
                target_branch,
                target_sha,
                head_sha: current_head,
                behind_before,
                conflicted_files: files,
                next_action,
            })
        }
    }
}

/// Enqueue a commit (default HEAD) into `refs/mq/queue/<id>` and `state.json`.
pub fn submit_item(repo: &GitRepo, paths: &MqPaths, opts: &SubmitOptions) -> Result<QueueItem> {
    paths.ensure_dirs()?;
    let (cfg, _, target_remote, target_branch) =
        load_trusted_target_config(repo, opts.local_only)?;

    if !opts.allow_dirty && !repo.is_worktree_clean()? {
        bail!("working tree has uncommitted changes (commit first or pass --allow-dirty)");
    }

    let spec = opts.branch.as_deref().unwrap_or("HEAD");
    let sha = repo
        .rev_parse(spec)
        .with_context(|| format!("cannot resolve branch/commit '{spec}'"))?;
    let branch_name = match &opts.branch {
        Some(b) => b.clone(),
        None => repo.current_branch().unwrap_or_else(|_| "HEAD".into()),
    };

    // If running inside a managed leased worktree, validate base ancestry + linearity and inherit metadata.
    let leased_meta = wt::prepare_leased_submit(repo, paths, &sha, opts.branch.as_deref())?;

    let mut effective_after: Vec<String> = Vec::new();
    if let Some(ref meta) = leased_meta {
        for dep in &meta.deps {
            if !effective_after.contains(dep) {
                effective_after.push(dep.clone());
            }
        }
    }
    for dep in &opts.after {
        if !effective_after.contains(dep) {
            effective_after.push(dep.clone());
        }
    }

    let queue_remote = effective_queue_remote(repo, &cfg, opts.local_only);
    let target_sha = latest_target_sha(repo, target_remote.as_deref(), &target_branch);

    // Pure-Git ~50 ms conflict preflight when there are no unlanded --after dependencies.
    if !opts.no_preflight
        && !target_sha.is_empty()
        && !has_unlanded_deps(repo, paths, &target_branch, cfg.queue.batch_size, &effective_after)
    {
        if let PreflightResult::Conflict { files } = repo.preflight_merge_clean(
            &target_sha,
            &sha,
            leased_meta.as_ref().map(|m| m.base_sha.as_str()),
        )? {
            return Err(anyhow::Error::new(PreflightConflictError {
                next_action: format!(
                    "Run git mq sync to rebase onto {target_branch} and resolve conflicts"
                ),
                target_branch,
                target_sha,
                conflicted_files: files,
            }));
        }
    }

    let raw_slug = opts.name.clone().unwrap_or_else(|| {
        if let Some(ref meta) = leased_meta {
            meta.lease_name.clone()
        } else if branch_name == "HEAD" {
            format!("commit-{}", &sha[..8.min(sha.len())])
        } else {
            branch_name.clone()
        }
    });
    let slug = sanitize_slug(&raw_slug);
    let short_sha = &sha[..8.min(sha.len())];
    let ts = now_unix();
    let id = format!("{slug}-{short_sha}");
    let ref_name = format!("{}{id}", cfg.queue.normalized_ref_prefix());

    if !cfg.hooks.pre_submit.trim().is_empty() {
        run_hook(&cfg.hooks.pre_submit, repo.root(), "MQ_SUBMIT_SHA", &sha)?;
    }

    repo.publish_queue_ref(queue_remote.as_deref(), &ref_name, &sha)?;

    let effective_replaces = opts.replaces.clone().or_else(|| {
        leased_meta
            .as_ref()
            .and_then(|m| m.replaces_failure_id.clone())
    });

    let effective_owner = opts
        .owner
        .clone()
        .or_else(|| leased_meta.as_ref().and_then(|m| m.owner.clone()));
    let effective_session = opts
        .session
        .clone()
        .or_else(|| leased_meta.as_ref().and_then(|m| m.session.clone()));

    let item = QueueItem {
        id: id.clone(),
        slug: slug.clone(),
        sha: sha.clone(),
        branch: branch_name,
        ref_name,
        priority: opts.priority,
        after: effective_after,
        submitted_at: ts,
        state: ItemState::Queued,
        landed_sha: None,
        finished_at: None,
        verify_secs: None,
        failure_summary: None,
        repro_cmd: None,
        submitted_by: effective_owner,
        session: effective_session,
        base_sha: leased_meta.as_ref().map(|m| m.base_sha.clone()),
        lease_id: leased_meta.as_ref().map(|m| m.lease_name.clone()),
        title: repo.commit_title_and_body(&sha).0,
        impact: None,
    };

    // Short StateLock RMW ONLY — never blocks on DrainLock while a batch is verifying.
    let new_ref_name = item.ref_name.clone();
    if let Err(err) = update_state(paths, repo, &target_branch, &target_sha, cfg.queue.batch_size, |state| {
        if let Some(ref old_id) = effective_replaces {
            if let Some(old_item) = state.items.iter().find(|i| i.id == *old_id) {
                if matches!(old_item.state, ItemState::Testing) {
                    bail!(
                        "item '{old_id}' is currently testing in an active batch; wait for completion before replacing"
                    );
                }
            }
            if *old_id != id {
                let old_queue_ref = format!("{}{old_id}", cfg.queue.normalized_ref_prefix());
                let _ = repo.delete_ref(queue_remote.as_deref(), &old_queue_ref);
            }
            let old_failed = format!("{}{old_id}", cfg.queue.normalized_failed_prefix());
            let old_claimed = format!("{}{old_id}", cfg.queue.normalized_claimed_prefix());
            let _ = repo.delete_ref(queue_remote.as_deref(), &old_failed);
            let _ = repo.delete_ref(queue_remote.as_deref(), &old_claimed);
            let _ = fs::remove_file(paths.failure_path(old_id));

            // Retarget any queued items depending on `old_id` to follow the replacement `id`.
            for queued_item in state
                .items
                .iter_mut()
                .filter(|i| matches!(i.state, ItemState::Queued) && i.id != *old_id && i.id != id)
            {
                if queued_item.after.iter().any(|d| d == old_id) {
                    let mut rewritten = Vec::with_capacity(queued_item.after.len());
                    for dep in &queued_item.after {
                        let next_dep = if dep == old_id { &id } else { dep };
                        if !rewritten.iter().any(|existing: &String| existing == next_dep) {
                            rewritten.push(next_dep.clone());
                        }
                    }
                    queued_item.after = rewritten;
                }
            }

            if *old_id != id {
                if let Some(old_item) = state.items.iter_mut().find(|i| i.id == *old_id) {
                    old_item.state = ItemState::Quarantined(QuarantineReason::Cancelled);
                    old_item.finished_at = Some(ts);
                    old_item.failure_summary = Some(format!("replaced by {id}"));
                }
            }
        }
        if let Some(existing) = state.items.iter_mut().find(|i| i.id == id) {
            *existing = item.clone();
        } else {
            state.items.push(item.clone());
        }
        if let Some(pid) = opts.register_watcher_pid {
            crate::engine::fixer::write_watcher_pid(&paths.root, &id, pid);
        }
        Ok(())
    }) {
        if effective_replaces.as_deref() != Some(id.as_str()) {
            let _ = repo.delete_ref(queue_remote.as_deref(), &new_ref_name);
        }
        return Err(err);
    }
    let post_submit = (|| -> Result<()> {
        if let Some(ref meta) = leased_meta {
            wt::mark_lease_submitted(repo, paths, &meta.lease_name, &id, &sha)?;
        }
        append_event(
            paths,
            &EventRecord {
                ts,
                kind: "submitted".into(),
                item_id: Some(id.clone()),
                batch_number: None,
                sha: Some(sha),
                duration_secs: None,
                detail: Some(format!("priority={}", opts.priority)),
            },
        )?;
        Ok(())
    })();
    if let Err(err) = post_submit {
        if opts.register_watcher_pid.is_some() {
            let _ = fs::remove_file(crate::engine::fixer::watcher_pid_path(&paths.root, &id));
        }
        return Err(err);
    }

    Ok(item)
}

/// True when any dependency in `deps` is not yet `Landed` (as a queue item or worktree lease).
fn has_unlanded_deps(
    repo: &GitRepo,
    paths: &MqPaths,
    target_branch: &str,
    batch_size: usize,
    deps: &[String],
) -> bool {
    if deps.is_empty() {
        return false;
    }
    let state = load_state(paths, repo, target_branch, "", batch_size);
    let lease_ctx = wt::build_lease_dep_context(paths, &state.items);
    deps.iter().any(|dep| {
        if lease_ctx.is_landed(dep) {
            return false;
        }
        let resolved = lease_ctx.resolve_id(dep);
        !state
            .items
            .iter()
            .any(|it| it.id == resolved && matches!(it.state, ItemState::Landed))
    })
}

/// Non-blocking background auto-drain: if the queue is not paused and `DrainLock` is free,
/// spawns a detached `current_exe() drain --once --until-empty` process logging to
/// `.git/mq/logs/auto-drain.log` and returns immediately. If `DrainLock` is already held,
/// does nothing and returns `Ok(false)` (zero error).
pub fn maybe_spawn_auto_drain(
    repo: &GitRepo,
    paths: &MqPaths,
    local_only: bool,
) -> Result<bool> {
    if paths.is_paused() || DrainLock::is_held(paths) {
        return Ok(false);
    }
    paths.ensure_dirs()?;
    let exe = std::env::current_exe().context("cannot locate current git-mq executable")?;
    let log_path = paths.logs_dir.join("auto-drain.log");
    let stdout_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .with_context(|| format!("failed to open {}", log_path.display()))?;
    let stderr_file = stdout_file.try_clone()?;

    let mut cmd = Command::new(exe);
    cmd.current_dir(repo.main_root())
        .args(["drain", "--once", "--until-empty"])
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file));
    if local_only {
        cmd.arg("--local-only");
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
    }
    let _child = cmd
        .spawn()
        .context("failed to spawn detached background git-mq drain")?;
    Ok(true)
}

/// Re-enqueue a quarantined item back to `Queued` and restore its queue ref.
pub fn retry_item(
    repo: &GitRepo,
    paths: &MqPaths,
    item_id: &str,
    local_only: bool,
) -> Result<QueueItem> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let target_remote = effective_remote(repo, &cfg, local_only);
    let queue_remote = effective_queue_remote(repo, &cfg, local_only);
    let target_branch = repo.detect_target_branch(target_remote.as_deref(), &cfg.queue.target_branch)?;

    let cloned = update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |state| {
        let item = state
            .items
            .iter_mut()
            .find(|i| i.id == item_id)
            .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;
        if matches!(item.state, ItemState::Testing) {
            bail!("item '{item_id}' is currently testing in an active batch");
        }
        let failed_ref = format!("{}{}", cfg.queue.normalized_failed_prefix(), item.id);
        let claimed_ref = format!("{}{}", cfg.queue.normalized_claimed_prefix(), item.id);
        repo.publish_queue_ref(queue_remote.as_deref(), &item.ref_name, &item.sha)?;
        repo.delete_ref(queue_remote.as_deref(), &failed_ref)?;
        let _ = repo.delete_ref(queue_remote.as_deref(), &claimed_ref);
        let _ = fs::remove_file(paths.failure_path(&item.id));

        item.state = ItemState::Queued;
        item.finished_at = None;
        item.failure_summary = None;
        item.submitted_at = now_unix();
        Ok(item.clone())
    })?;

    append_event(
        paths,
        &EventRecord {
            ts: now_unix(),
            kind: "retried".into(),
            item_id: Some(cloned.id.clone()),
            batch_number: None,
            sha: Some(cloned.sha.clone()),
            duration_secs: None,
            detail: None,
        },
    )?;
    Ok(cloned)
}

/// Cancel a queued or quarantined item, removing its queue/failure refs and marking it `Cancelled`.
/// Refuses items currently `Testing` in an active batch so a cancelled commit cannot race onto target.
pub fn cancel_item(
    repo: &GitRepo,
    paths: &MqPaths,
    item_id: &str,
    local_only: bool,
) -> Result<QueueItem> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let target_remote = effective_remote(repo, &cfg, local_only);
    let queue_remote = effective_queue_remote(repo, &cfg, local_only);
    let target_branch = repo.detect_target_branch(target_remote.as_deref(), &cfg.queue.target_branch)?;

    let cloned = update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |state| {
        let item = state
            .items
            .iter_mut()
            .find(|i| i.id == item_id)
            .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;
        if matches!(item.state, ItemState::Testing) {
            bail!("item '{item_id}' is currently testing in an active batch; wait for completion or pause queue");
        }
        let failed_ref = format!("{}{}", cfg.queue.normalized_failed_prefix(), item.id);
        let claimed_ref = format!("{}{}", cfg.queue.normalized_claimed_prefix(), item.id);
        repo.delete_ref(queue_remote.as_deref(), &item.ref_name)?;
        repo.delete_ref(queue_remote.as_deref(), &failed_ref)?;
        let _ = repo.delete_ref(queue_remote.as_deref(), &claimed_ref);
        let _ = fs::remove_file(paths.failure_path(&item.id));
        item.state = ItemState::Quarantined(QuarantineReason::Cancelled);
        item.finished_at = Some(now_unix());
        item.failure_summary = Some("cancelled by user".into());
        Ok(item.clone())
    })?;

    append_event(
        paths,
        &EventRecord {
            ts: now_unix(),
            kind: "cancelled".into(),
            item_id: Some(cloned.id.clone()),
            batch_number: None,
            sha: Some(cloned.sha.clone()),
            duration_secs: None,
            detail: None,
        },
    )?;
    Ok(cloned)
}

/// Bump an item's priority (used by TUI `[P]` control).
pub fn bump_item_priority(repo: &GitRepo, paths: &MqPaths, item_id: &str) -> Result<Priority> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let target_branch = repo.detect_target_branch(None, &cfg.queue.target_branch)?;
    update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |state| {
        let item = state
            .items
            .iter_mut()
            .find(|i| i.id == item_id)
            .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;
        item.priority = item.priority.bump();
        Ok(item.priority)
    })
}

/// Run the continuous foreground drain loop (`git mq drain` without `--once`).
pub fn run_daemon_loop(repo: &GitRepo, paths: &MqPaths, opts: &DrainOptions) -> Result<()> {
    let (cfg, _) = load_trusted_config(
        repo,
        None,
        opts.config_override.as_deref(),
        opts.verify_cmd.as_deref(),
    )?;
    let poll = Duration::from_secs(cfg.queue.poll_secs.max(1));

    let target_branch = repo.detect_target_branch(None, &cfg.queue.target_branch)?;
    let _ = update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |st| {
        st.daemon_pid = Some(std::process::id());
        Ok(())
    });

    loop {
        if !paths.is_paused() {
            let _ = drain_once(repo, paths, opts);
        }
        std::thread::sleep(poll);
    }
}

/// Persist landed state, emit audit events, and run the `post_land` hook if configured.
#[allow(clippy::too_many_arguments)]
pub fn record_landed(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    target_branch: &str,
    batch_number: u64,
    sub: &[QueueItem],
    candidate_sha: &str,
    verify_secs: f64,
    state: &mut QueueState,
) {
    let fin = now_unix();
    state.target_sha = candidate_sha.to_string();
    for it in sub {
        if let Some(rec) = state.items.iter_mut().find(|x| x.id == it.id) {
            rec.state = ItemState::Landed;
            rec.landed_sha = Some(candidate_sha.to_string());
            rec.finished_at = Some(fin);
            rec.verify_secs = Some(verify_secs);
        }
        let _ = append_event(
            paths,
            &EventRecord {
                ts: fin,
                kind: "landed".into(),
                item_id: Some(it.id.clone()),
                batch_number: Some(batch_number),
                sha: Some(candidate_sha.to_string()),
                duration_secs: Some(verify_secs),
                detail: None,
            },
        );
    }
    if !cfg.hooks.post_land.trim().is_empty() {
        let payload_path = paths.root.join("last_landed.json");
        let payload = serde_json::json!({
            "target_branch": target_branch,
            "sha": candidate_sha,
            "items": sub.iter().map(|i| &i.id).collect::<Vec<_>>(),
        });
        if let Ok(b) = serde_json::to_vec(&payload) {
            let _ = write_atomic(&payload_path, &b);
            let _ = run_hook(
                &cfg.hooks.post_land,
                repo.root(),
                "MQ_LANDED_JSON",
                &payload_path.display().to_string(),
            );
        }
    }
}

/// Quarantine an item, write its `<=2 KB` `failure.json`, move its ref, and run `on_fail`.
pub fn quarantine_item(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    remote: Option<&str>,
    state: &mut QueueState,
    item_id: &str,
    detail: &BatchFailDetail,
) -> Result<()> {
    let ts = now_unix();
    let Some(item) = state.items.iter_mut().find(|i| i.id == item_id) else {
        return Ok(());
    };

    let failed_ref = format!("{}{}", cfg.queue.normalized_failed_prefix(), item.id);
    let short_sha = &item.sha[..8.min(item.sha.len())];
    let short_base = &detail.base_sha[..8.min(detail.base_sha.len())];
    let lease_info = item
        .lease_id
        .as_deref()
        .and_then(|lname| wt::read_lease_unlocked(paths, lname));
    let lease_dependents = if let Some(ref l) = lease_info {
        let all = wt::load_all_leases_unlocked(paths);
        wt::live_dependents(&all, &l.name)
    } else {
        Vec::new()
    };
    let retry_command = if let Some(ref l) = lease_info {
        format!(
            "cd {} && git mq sync && git mq submit --replaces {} --wait",
            l.path, item.id
        )
    } else {
        format!(
            "git mq wt new fix-{} --owner agent # cherry-pick {} onto {}, then: git mq submit --replaces {} --wait",
            item.slug, short_sha, short_base, item.id
        )
    };
    let next_action = match detail.reason {
        QuarantineReason::RebaseConflict => {
            format!("Resolve rebase conflict on {short_base} and re-submit with `git mq submit`.")
        }
        QuarantineReason::DepFailed => {
            "Fix the failed upstream dependency first, then run `git mq retry`.".into()
        }
        _ => format!("Fix failing gate '{}' and run `git mq submit`.", detail.gate),
    };

    let report = FailureReport {
        schema_version: 1,
        kind: CARD_KIND_QUARANTINED.into(),
        item_id: item.id.clone(),
        slug: item.slug.clone(),
        sha: item.sha.clone(),
        base_sha: detail.base_sha.clone(),
        reason: detail.reason,
        gate: detail.gate.clone(),
        exit_code: detail.exit_code,
        summary: detail.summary.clone(),
        tail: detail.tail.clone(),
        retry_command: retry_command.clone(),
        next_action,
        log_path: detail.log_path.clone(),
        failed_ref: failed_ref.clone(),
        submitted_by: item.submitted_by.clone(),
        session: item.session.clone(),
        origin_session: lease_info
            .as_ref()
            .and_then(|l| l.origin_session.clone())
            .or_else(|| item.session.clone()),
        worktree_path: lease_info.as_ref().map(|l| l.path.clone()),
        branch: lease_info
            .as_ref()
            .map(|l| l.branch.clone())
            .or_else(|| Some(item.branch.clone())),
        lease_id: item.lease_id.clone(),
        deps: item.after.clone(),
        dependents: lease_dependents,
        commits: Vec::new(),
        diff_stat: None,
        timestamp: ts,
    };

    let json = report.to_bounded_json();
    let fail_path = paths.failure_path(&item.id);
    write_atomic(&fail_path, json.as_bytes())?;
    repo.move_to_failed_ref(remote, &item.ref_name, &failed_ref, &item.sha)?;

    item.state = ItemState::Quarantined(detail.reason);
    item.finished_at = Some(ts);
    item.failure_summary = Some(detail.summary.clone());
    item.repro_cmd = Some(retry_command);

    state.lifetime_quarantined += 1;
    if detail.reason == QuarantineReason::RebaseConflict {
        state.lifetime_conflicts += 1;
    } else if matches!(detail.reason, QuarantineReason::GateFailed | QuarantineReason::Timeout) {
        state.lifetime_gate_failures += 1;
    }

    append_event(
        paths,
        &EventRecord {
            ts,
            kind: "quarantined".into(),
            item_id: Some(item.id.clone()),
            batch_number: Some(state.batch_counter),
            sha: Some(item.sha.clone()),
            duration_secs: None,
            detail: Some(format!("{}: {}", detail.reason, detail.summary)),
        },
    )?;

    if !cfg.hooks.on_fail.trim().is_empty() {
        let fail_path_str = fail_path.display().to_string();
        let mut envs: Vec<(&str, &str)> = vec![
            ("MQ_FAILURE_JSON", &fail_path_str),
            ("MQ_ITEM_ID", &item.id),
        ];
        if let Some(ref owner) = item.submitted_by {
            envs.push(("MQ_SUBMITTED_BY", owner));
        }
        if let Some(ref session) = item.session {
            envs.push(("MQ_SESSION", session));
        }
        let _ = run_hook_envs(&cfg.hooks.on_fail, repo.root(), &envs);
    }
    Ok(())
}

fn sanitize_slug(raw: &str) -> String {
    let mut out = String::new();
    for c in raw.chars() {
        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
            out.push(c.to_ascii_lowercase());
        } else if (c == '/' || c == ' ' || c == '.') && !out.ends_with('-') {
            out.push('-');
        }
    }
    let trimmed = out.trim_matches('-');
    if trimmed.is_empty() {
        "item".into()
    } else {
        trimmed.chars().take(40).collect()
    }
}
