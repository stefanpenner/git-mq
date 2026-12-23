use anyhow::Result;
use std::fs::{self, OpenOptions};
use std::io::Write;

use crate::core::failure::FailureReport;
use crate::core::state::{EventRecord, QueueState};
use crate::engine::git::GitRepo;
use crate::engine::lock::{write_atomic, MqPaths, StateLock};
use crate::engine::metrics::now_unix;

/// Load `state.json` from `<git-common-dir>/mq/state.json` or initialize a clean default.
pub fn load_state(
    paths: &MqPaths,
    repo: &GitRepo,
    target_branch: &str,
    target_sha: &str,
    default_batch_size: usize,
) -> QueueState {
    strict_state(paths, repo, target_branch, target_sha, default_batch_size).unwrap_or_default()
}

pub(crate) fn strict_state(
    paths: &MqPaths,
    repo: &GitRepo,
    target_branch: &str,
    target_sha: &str,
    default_batch_size: usize,
) -> Result<QueueState> {
    if paths.state_file.try_exists()? {
        let mut s: QueueState = serde_json::from_slice(&fs::read(&paths.state_file)?)?;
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
        return Ok(s);
    }
    Ok(QueueState {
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
        failure_receipts: Vec::new(),
        replacements: std::collections::BTreeMap::new(),
        items: Vec::new(),
    })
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
    let mut state = strict_state(paths, repo, target_branch, target_sha, default_batch_size)?;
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
    let mut state = strict_state(paths, repo, "", "", 4)?;
    state.prune_cancelled_items(|id| {
        crate::engine::fixer::active_watcher_pid(&paths.root, id).is_some()
    });
    state.paused = paused;
    state.repo_name = repo.repo_name();
    state.updated_at = now_unix();
    save_state(paths, &state)?;
    Ok(state)
}

/// Append a structured JSONL event to `events.jsonl` as a single atomic `O_APPEND` write.
pub fn append_event(paths: &MqPaths, event: &EventRecord) -> Result<()> {
    paths.ensure_dirs()?;
    let mut line = serde_json::to_string(event)?;
    line.push('\n');
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.events_file)?;
    f.write_all(line.as_bytes())?;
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
