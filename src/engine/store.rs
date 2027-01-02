use anyhow::{Context, Result};
use std::fs::OpenOptions;
use std::io::Write;

use crate::core::failure::FailureReport;
use crate::core::state::{EventRecord, QueueState};
use crate::engine::brake::Brake;
use crate::engine::git::GitRepo;
use crate::engine::ledger_io;
use crate::engine::lock::{write_atomic, MqPaths, StateLock};
use crate::engine::metrics::now_unix;
use std::time::Instant;

impl Brake {
    pub fn set(&self, paths: &MqPaths) -> Result<()> {
        let _lock = StateLock::acquire_blocking(paths)?;
        write_atomic(&paths.root.join("brake.json"), &serde_json::to_vec(self)?)
    }

    pub fn status(paths: &MqPaths) -> Result<Self> {
        let lock = StateLock::acquire_blocking(paths)?;
        Self::read(paths, &lock)
    }

    pub(crate) fn read(paths: &MqPaths, _lock: &StateLock) -> Result<Self> {
        match std::fs::read(paths.root.join("brake.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes).context("invalid brake.json"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).context("cannot read brake.json"),
        }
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
    strict_state(paths, repo, target_branch, target_sha, default_batch_size).unwrap_or_default()
}

pub(crate) fn strict_state(
    paths: &MqPaths,
    repo: &GitRepo,
    target_branch: &str,
    target_sha: &str,
    default_batch_size: usize,
) -> Result<QueueState> {
    if let Some(mut s) = ledger_io::load_queue_state(paths)? {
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
        lifetime_landed: 0,
        lifetime_quarantined: 0,
        lifetime_conflicts: 0,
        lifetime_gate_failures: 0,
        failure_receipts: Vec::new(),
        replacements: std::collections::BTreeMap::new(),
        items: Vec::new(),
    })
}

/// Atomically persist `QueueState` into `ledger.log` (with compact `state.json` mirror).
pub fn save_state(paths: &MqPaths, state: &QueueState) -> Result<()> {
    ledger_io::save_queue_state_locked(paths, None, state, 0)
}

/// Perform an atomic, `StateLock`-serialized read-modify-write on `QueueState` via `ledger.log`.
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
    let (_state_lock, before, mut state, lock_wait_us) =
        begin_update(paths, repo, target_branch, target_sha, default_batch_size)?;
    let result = mutate(&mut state)?;
    finish_update(paths, repo, Some(&before), &mut state, lock_wait_us).map(|()| result)
}

fn begin_update(
    paths: &MqPaths,
    repo: &GitRepo,
    target_branch: &str,
    target_sha: &str,
    default_batch_size: usize,
) -> Result<(StateLock, QueueState, QueueState, u64)> {
    let lock_started = Instant::now();
    let lock = StateLock::acquire_blocking(paths)?;
    let lock_wait_us = lock_started.elapsed().as_micros().max(1) as u64;
    let state = strict_state(paths, repo, target_branch, target_sha, default_batch_size)?;
    let before = state.clone();
    Ok((lock, before, state, lock_wait_us))
}

fn finish_update(
    paths: &MqPaths,
    repo: &GitRepo,
    before: Option<&QueueState>,
    state: &mut QueueState,
    lock_wait_us: u64,
) -> Result<()> {
    state.prune_cancelled_items(|id| crate::engine::fixer::active_watcher_pid(&paths.root, id).is_some());
    state.repo_name = repo.repo_name();
    state.paused = paths.is_paused();
    state.updated_at = now_unix();
    ledger_io::save_queue_state_locked(paths, before, state, lock_wait_us)
}

/// Atomically toggle the queue paused sentinel and sync `QueueState` under `StateLock`.
pub fn set_queue_paused(repo: &GitRepo, paths: &MqPaths, paused: bool) -> Result<QueueState> {
    let lock_started = Instant::now();
    let _state_lock = StateLock::acquire_blocking(paths)?;
    let lock_wait_us = lock_started.elapsed().as_micros().max(1) as u64;
    paths.set_paused(paused)?;
    let mut state = strict_state(paths, repo, "", "", 4)?;
    let before = state.clone();
    state.prune_cancelled_items(|id| {
        crate::engine::fixer::active_watcher_pid(&paths.root, id).is_some()
    });
    state.paused = paused;
    state.repo_name = repo.repo_name();
    state.updated_at = now_unix();
    ledger_io::save_queue_state_locked(paths, Some(&before), &state, lock_wait_us)?;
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

/// Read all persisted `<=2 KB` `FailureReport` cards from `ledger.log`, newest first.
pub fn load_failures(paths: &MqPaths) -> Result<Vec<FailureReport>> {
    ledger_io::load_all_failures(paths)
}
