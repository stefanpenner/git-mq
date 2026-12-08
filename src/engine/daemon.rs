use anyhow::{anyhow, bail, Context, Result};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::core::failure::FailureReport;
use crate::core::state::{EventRecord, ItemState, Priority, QuarantineReason, QueueItem, QueueState};
use crate::engine::config::{load_trusted_config, MqConfig};
use crate::engine::drain::{drain_once, effective_remote, BatchFailDetail, DrainOptions};
use crate::engine::git::{GitRepo, RebaseOutcome};
use crate::engine::lock::{write_atomic, DrainLock, MqPaths};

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
    pub local_only: bool,
    pub allow_dirty: bool,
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
            if s.repo_name.is_empty() {
                s.repo_name = repo.repo_name();
            }
            if !target_branch.is_empty() {
                s.target_branch = target_branch.to_string();
            }
            if !target_sha.is_empty() {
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
        items: Vec::new(),
    }
}

/// Atomically persist `state.json`.
pub fn save_state(paths: &MqPaths, state: &QueueState) -> Result<()> {
    paths.ensure_dirs()?;
    let bytes = serde_json::to_vec_pretty(state)?;
    write_atomic(&paths.state_file, &bytes)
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
    let status = if cfg!(windows) {
        Command::new("cmd")
            .args(["/C", cmd])
            .current_dir(cwd)
            .env(env_key, env_val)
            .status()?
    } else {
        Command::new("sh")
            .args(["-c", cmd])
            .current_dir(cwd)
            .env(env_key, env_val)
            .status()?
    };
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

/// Rebase the current clean worktree onto the latest target branch tip.
pub fn sync_worktree(repo: &GitRepo, local_only: bool) -> Result<SyncReport> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    if !repo.is_worktree_clean()? {
        bail!("working tree has uncommitted changes (commit or stash before running `git mq sync`)");
    }
    let remote = effective_remote(repo, &cfg, local_only);
    let target_branch = repo.detect_target_branch(remote.as_deref(), &cfg.queue.target_branch)?;
    if let Some(ref rem) = remote {
        let _ = repo.fetch_queue_and_target(rem, &target_branch, &cfg.queue.normalized_ref_prefix());
    }
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    if target_sha.is_empty() {
        bail!("cannot resolve target branch '{target_branch}'");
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
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;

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

    let raw_slug = opts.name.clone().unwrap_or_else(|| {
        if branch_name == "HEAD" {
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

    let remote = effective_remote(repo, &cfg, opts.local_only);
    let target_branch = repo.detect_target_branch(remote.as_deref(), &cfg.queue.target_branch)?;
    let target_sha = repo
        .rev_parse_opt(&format!("refs/heads/{target_branch}"))
        .or_else(|| {
            remote
                .as_deref()
                .and_then(|r| repo.rev_parse_opt(&format!("refs/remotes/{r}/{target_branch}")))
        })
        .unwrap_or_default();

    repo.publish_queue_ref(remote.as_deref(), &ref_name, &sha)?;

    let _lock = DrainLock::acquire_blocking(paths)?;
    let mut state = load_state(paths, repo, &target_branch, &target_sha, cfg.queue.batch_size);

    let item = QueueItem {
        id: id.clone(),
        slug: slug.clone(),
        sha: sha.clone(),
        branch: branch_name,
        ref_name,
        priority: opts.priority,
        after: opts.after.clone(),
        submitted_at: ts,
        state: ItemState::Queued,
        landed_sha: None,
        finished_at: None,
        verify_secs: None,
        failure_summary: None,
        repro_cmd: None,
    };

    if let Some(existing) = state.items.iter_mut().find(|i| i.id == id) {
        *existing = item.clone();
    } else {
        state.items.push(item.clone());
    }
    state.updated_at = ts;
    save_state(paths, &state)?;
    append_event(
        paths,
        &EventRecord {
            ts,
            kind: "submitted".into(),
            item_id: Some(id),
            batch_number: None,
            sha: Some(sha),
            duration_secs: None,
            detail: Some(format!("priority={}", opts.priority)),
        },
    )?;

    Ok(item)
}

/// Re-enqueue a quarantined item back to `Queued` and restore its queue ref.
pub fn retry_item(
    repo: &GitRepo,
    paths: &MqPaths,
    item_id: &str,
    local_only: bool,
) -> Result<QueueItem> {
    let _lock = DrainLock::acquire_blocking(paths)?;
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let remote = effective_remote(repo, &cfg, local_only);
    let target_branch = repo.detect_target_branch(remote.as_deref(), &cfg.queue.target_branch)?;
    let mut state = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);

    let item = state
        .items
        .iter_mut()
        .find(|i| i.id == item_id)
        .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;

    let failed_ref = format!("{}{}", cfg.queue.normalized_failed_prefix(), item.id);
    repo.publish_queue_ref(remote.as_deref(), &item.ref_name, &item.sha)?;
    repo.delete_ref(remote.as_deref(), &failed_ref)?;

    item.state = ItemState::Queued;
    item.finished_at = None;
    item.failure_summary = None;
    item.submitted_at = now_unix();
    let cloned = item.clone();

    state.updated_at = now_unix();
    save_state(paths, &state)?;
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

/// Cancel a queued item, removing its queue ref and marking it `Quarantined(Cancelled)`.
pub fn cancel_item(
    repo: &GitRepo,
    paths: &MqPaths,
    item_id: &str,
    local_only: bool,
) -> Result<QueueItem> {
    let _lock = DrainLock::acquire_blocking(paths)?;
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let remote = effective_remote(repo, &cfg, local_only);
    let target_branch = repo.detect_target_branch(remote.as_deref(), &cfg.queue.target_branch)?;
    let mut state = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);

    let item = state
        .items
        .iter_mut()
        .find(|i| i.id == item_id)
        .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;

    let failed_ref = format!("{}{}", cfg.queue.normalized_failed_prefix(), item.id);
    repo.delete_ref(remote.as_deref(), &item.ref_name)?;
    repo.delete_ref(remote.as_deref(), &failed_ref)?;
    let _ = fs::remove_file(paths.failure_path(&item.id));
    item.state = ItemState::Quarantined(QuarantineReason::Cancelled);
    item.finished_at = Some(now_unix());
    item.failure_summary = Some("cancelled by user".into());
    let cloned = item.clone();

    state.updated_at = now_unix();
    save_state(paths, &state)?;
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
    let _lock = DrainLock::acquire_blocking(paths)?;
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let target_branch = repo.detect_target_branch(None, &cfg.queue.target_branch)?;
    let mut state = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
    let item = state
        .items
        .iter_mut()
        .find(|i| i.id == item_id)
        .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;
    item.priority = item.priority.bump();
    let prio = item.priority;
    state.updated_at = now_unix();
    save_state(paths, &state)?;
    Ok(prio)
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
    let mut st = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
    st.daemon_pid = Some(std::process::id());
    let _ = save_state(paths, &st);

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
    let retry_command = format!(
        "git checkout -B {} {} && git rebase {} && git mq submit --name {}",
        item.slug, short_sha, short_base, item.slug
    );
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
        let _ = run_hook(
            &cfg.hooks.on_fail,
            repo.root(),
            "MQ_FAILURE_JSON",
            &fail_path.display().to_string(),
        );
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
