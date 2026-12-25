use anyhow::{bail, Result};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::time::{Duration, UNIX_EPOCH};

use crate::core::state::{ItemState, QueueState};
use crate::engine::config::{load_trusted_config, load_trusted_target_config};
use crate::engine::drain::{drain_once, effective_queue_remote, DrainOptions};
use crate::engine::git::{GitRepo, RebaseOutcome};
use crate::engine::lock::MqPaths;
use crate::engine::metrics::now_unix;
use crate::engine::proc::shell_command;
use crate::engine::store::update_state;
use crate::engine::wt;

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

/// Execute a configured shell hook (`pre_submit`, `post_land`, or `on_fail`).
pub fn run_hook(cmd: &str, cwd: &Path, env_key: &str, env_val: &str) -> Result<()> {
    run_hook_envs(cmd, cwd, &[(env_key, env_val)])
}

/// Execute a configured shell hook with multiple environment variables.
pub fn run_hook_envs(cmd: &str, cwd: &Path, envs: &[(&str, &str)]) -> Result<()> {
    run_hook_envs_clean(cmd, cwd, envs, &[])
}

/// Execute a configured shell hook with explicit environment variables and removed inherited keys.
pub fn run_hook_envs_clean(
    cmd: &str,
    cwd: &Path,
    envs: &[(&str, &str)],
    remove_envs: &[&str],
) -> Result<()> {
    let mut command = shell_command(cmd);
    command.current_dir(cwd);
    for k in remove_envs {
        command.env_remove(k);
    }
    for (k, v) in envs {
        command.env(k, v);
    }
    let status = command.status()?;
    if !status.success() {
        bail!("hook '{cmd}' failed with status {status}");
    }
    Ok(())
}

/// Execute a configured shell hook with multiple environment variables and a hard timeout.
pub fn run_hook_envs_bounded(
    cmd: &str,
    cwd: &Path,
    envs: &[(&str, &str)],
    timeout_secs: u64,
) -> Result<()> {
    let mut command = shell_command(cmd);
    command.current_dir(cwd);
    for (k, v) in envs {
        command.env(k, v);
    }
    let stem = std::env::temp_dir().join(format!("git-mq-hook-{}", std::process::id()));
    let out = crate::engine::proc::run_isolated(
        &mut command,
        &stem,
        None,
        timeout_secs.max(1),
        false,
    )?;
    if out.timed_out {
        bail!("hook '{cmd}' timed out after {timeout_secs}s");
    }
    if out.exit_code != Some(0) {
        bail!("hook '{cmd}' failed with exit {:?}", out.exit_code);
    }
    Ok(())
}

/// Spawn a configured shell hook detached in the background (non-blocking, stdio redirected to null).
pub fn spawn_hook_detached(cmd: &str, cwd: &Path, env_key: &str, env_val: &str) -> Result<()> {
    spawn_hook_detached_envs_clean(cmd, cwd, &[(env_key, env_val)], &[])
}

/// Spawn a detached background shell hook with explicit environment variables and removed inherited keys.
pub fn spawn_hook_detached_envs_clean(
    cmd: &str,
    cwd: &Path,
    envs: &[(&str, &str)],
    remove_envs: &[&str],
) -> Result<()> {
    let mut command = shell_command(cmd);
    command
        .current_dir(cwd)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    for k in remove_envs {
        command.env_remove(k);
    }
    for (k, v) in envs {
        command.env(k, v);
    }
    let _child = command.spawn()?;
    Ok(())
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

const IDLE_FALLBACK_TIMEOUT: Duration = Duration::from_secs(60);
const LEASE_EXPIRY_MARGIN_SECS: u64 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitOutcome {
    Changed,
    TimedOut,
}

#[cfg(target_os = "macos")]
mod watcher {
    use super::WaitOutcome;
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    const VNODE_EVENTS: u32 = libc::NOTE_WRITE
        | libc::NOTE_RENAME
        | libc::NOTE_DELETE
        | libc::NOTE_EXTEND
        | libc::NOTE_ATTRIB;

    /// RAII macOS `kqueue` directory watcher (`EVFILT_VNODE`).
    /// Always closes both `dir_fd` and `kq_fd` on drop.
    pub(crate) struct DirWatcher {
        dir_path: PathBuf,
        kq_fd: libc::c_int,
        dir_fd: libc::c_int,
    }

    impl DirWatcher {
        pub(crate) fn new(dir: &Path) -> std::io::Result<Self> {
            std::fs::create_dir_all(dir)?;
            let kq_fd = unsafe { libc::kqueue() };
            if kq_fd < 0 {
                return Err(std::io::Error::last_os_error());
            }
            // Prevent child processes (git, gates) from inheriting the kqueue fd.
            unsafe {
                libc::fcntl(kq_fd, libc::F_SETFD, libc::FD_CLOEXEC);
            }

            let mut watcher = Self {
                dir_path: dir.to_path_buf(),
                kq_fd,
                dir_fd: -1,
            };
            watcher.register_dir()?;
            Ok(watcher)
        }

        fn register_dir(&mut self) -> std::io::Result<()> {
            if self.dir_fd >= 0 {
                unsafe {
                    libc::close(self.dir_fd);
                }
                self.dir_fd = -1;
            }
            std::fs::create_dir_all(&self.dir_path)?;
            let c_path = CString::new(self.dir_path.as_os_str().as_bytes()).map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "path contains NUL")
            })?;
            let dir_fd = unsafe { libc::open(c_path.as_ptr(), libc::O_EVTONLY | libc::O_CLOEXEC) };
            if dir_fd < 0 {
                return Err(std::io::Error::last_os_error());
            }
            self.dir_fd = dir_fd;

            let change = libc::kevent {
                ident: dir_fd as libc::uintptr_t,
                filter: libc::EVFILT_VNODE,
                flags: libc::EV_ADD | libc::EV_ENABLE | libc::EV_CLEAR,
                fflags: VNODE_EVENTS,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            let rc = unsafe {
                libc::kevent(
                    self.kq_fd,
                    &change,
                    1,
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null(),
                )
            };
            if rc < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        }

        /// Non-blocking drain of any already-queued vnode events (e.g. from our own writes).
        pub(crate) fn drain_pending(&mut self) {
            let zero = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
            loop {
                let n = unsafe {
                    libc::kevent(self.kq_fd, std::ptr::null(), 0, &mut ev, 1, &zero)
                };
                if n <= 0 {
                    break;
                }
                if (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME)) != 0 {
                    let _ = self.register_dir();
                }
            }
        }

        pub(crate) fn wait(&mut self, timeout: Duration) -> WaitOutcome {
            let deadline = Instant::now() + timeout;
            let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let ts = libc::timespec {
                    tv_sec: remaining.as_secs() as libc::time_t,
                    tv_nsec: remaining.subsec_nanos() as libc::c_long,
                };
                let n = unsafe {
                    libc::kevent(self.kq_fd, std::ptr::null(), 0, &mut ev, 1, &ts)
                };
                if n > 0 {
                    if (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME)) != 0 {
                        let _ = self.register_dir();
                    }
                    return WaitOutcome::Changed;
                }
                if n == 0 {
                    return WaitOutcome::TimedOut;
                }
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    if Instant::now() >= deadline {
                        return WaitOutcome::TimedOut;
                    }
                    continue;
                }
                // Unexpected kqueue error: sleep the remaining duration to avoid busy-spinning.
                let rem = deadline.saturating_duration_since(Instant::now());
                if !rem.is_zero() {
                    std::thread::sleep(rem);
                }
                return WaitOutcome::TimedOut;
            }
        }
    }

    impl Drop for DirWatcher {
        fn drop(&mut self) {
            if self.dir_fd >= 0 {
                unsafe {
                    libc::close(self.dir_fd);
                }
                self.dir_fd = -1;
            }
            if self.kq_fd >= 0 {
                unsafe {
                    libc::close(self.kq_fd);
                }
                self.kq_fd = -1;
            }
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod watcher {
    use super::WaitOutcome;
    use std::path::Path;
    use std::time::Duration;

    pub(crate) struct DirWatcher;

    impl DirWatcher {
        pub(crate) fn new(dir: &Path) -> std::io::Result<Self> {
            std::fs::create_dir_all(dir)?;
            Ok(Self)
        }

        pub(crate) fn drain_pending(&mut self) {}

        pub(crate) fn wait(&mut self, timeout: Duration) -> WaitOutcome {
            std::thread::sleep(timeout);
            WaitOutcome::TimedOut
        }
    }
}

fn hash_path_stat(path: &Path, h: &mut DefaultHasher) {
    if let Ok(meta) = std::fs::metadata(path) {
        1u8.hash(h);
        meta.len().hash(h);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            meta.ino().hash(h);
        }
        if let Ok(mt) = meta.modified() {
            if let Ok(d) = mt.duration_since(UNIX_EPOCH) {
                d.as_nanos().hash(h);
            }
        }
    } else {
        0u8.hash(h);
    }
}

/// Cheap `stat()`-only fingerprint of queue metadata and Git refs (zero subprocesses, zero writes).
pub(crate) fn idle_fingerprint(
    paths: &MqPaths,
    common_dir: &Path,
    ref_prefix: &str,
    target_branch: &str,
) -> u64 {
    let mut h = DefaultHasher::new();
    let trimmed_prefix = ref_prefix.trim_end_matches('/');
    let queue_refs_dir = common_dir.join(trimmed_prefix);
    let target_ref = common_dir.join("refs").join("heads").join(target_branch);
    let heads_dir = common_dir.join("refs").join("heads");
    let packed_refs = common_dir.join("packed-refs");

    for p in [
        paths.state_file.as_path(),
        paths.paused_file.as_path(),
        paths.leases_dir.as_path(),
        queue_refs_dir.as_path(),
        target_ref.as_path(),
        heads_dir.as_path(),
        packed_refs.as_path(),
    ] {
        hash_path_stat(p, &mut h);
    }
    h.finish()
}

/// Fast local check (zero `git` subprocesses) for whether `state.json` has no queued or testing items.
pub(crate) fn queue_is_idle(paths: &MqPaths) -> bool {
    let Ok(bytes) = std::fs::read(&paths.state_file) else {
        return false;
    };
    let Ok(state) = serde_json::from_slice::<QueueState>(&bytes) else {
        return false;
    };
    state.active_batch.is_none()
        && !state
            .items
            .iter()
            .any(|i| matches!(i.state, ItemState::Queued | ItemState::Testing))
}

/// Returns `true` if any active worktree lease is expired, within `margin_secs` of expiry,
/// or has a dead worker PID.
pub(crate) fn has_lease_near_expiry(paths: &MqPaths, now: u64, margin_secs: u64) -> bool {
    if !paths.leases_dir.exists() {
        return false;
    }
    let cutoff = now.saturating_add(margin_secs);
    wt::load_all_leases_unlocked(paths).into_iter().any(|lease| {
        lease.state == wt::LeaseState::Active
            && (lease.expires_at <= cutoff || lease.worker_dead())
    })
}

fn next_idle_timeout(
    paths: &MqPaths,
    poll: Duration,
    remote_sync: bool,
    queue_idle: bool,
    paused: bool,
    now: u64,
) -> Duration {
    if remote_sync {
        return poll;
    }
    if paused {
        return IDLE_FALLBACK_TIMEOUT;
    }
    if !queue_idle {
        return poll;
    }
    let mut timeout = IDLE_FALLBACK_TIMEOUT;
    if paths.leases_dir.exists() {
        for lease in wt::load_all_leases_unlocked(paths) {
            if lease.state == wt::LeaseState::Active {
                if lease.expires_at <= now || lease.worker_dead() {
                    return Duration::from_secs(1);
                }
                let remaining = Duration::from_secs(lease.expires_at.saturating_sub(now).max(1));
                if remaining < timeout {
                    timeout = remaining;
                }
            }
        }
    }
    timeout
}

/// Run the continuous foreground drain loop (`git mq drain` without `--once`).
pub fn run_daemon_loop(repo: &GitRepo, paths: &MqPaths, opts: &DrainOptions) -> Result<()> {
    paths.ensure_dirs()?;
    let (cfg, _) = load_trusted_config(
        repo,
        None,
        opts.config_override.as_deref(),
        opts.verify_cmd.as_deref(),
    )?;
    let poll = Duration::from_secs(cfg.queue.poll_secs.max(1));
    let remote_sync = effective_queue_remote(repo, &cfg, opts.local_only).is_some();
    let ref_prefix = cfg.queue.normalized_ref_prefix();

    let target_branch = repo.detect_target_branch(None, &cfg.queue.target_branch)?;
    let _ = update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |st| {
        st.daemon_pid = Some(std::process::id());
        Ok(())
    });

    let mut dir_watcher = watcher::DirWatcher::new(&paths.root).ok();
    let mut force_drain = true;
    let mut was_idle = false;
    let mut last_fp: Option<u64> = None;

    loop {
        let paused = paths.is_paused();
        if !paused {
            let now = now_unix();
            let cur_fp = idle_fingerprint(paths, repo.common_dir(), &ref_prefix, &target_branch);
            let can_skip = !force_drain
                && !remote_sync
                && was_idle
                && last_fp == Some(cur_fp)
                && !has_lease_near_expiry(paths, now, LEASE_EXPIRY_MARGIN_SECS);

            if !can_skip {
                match drain_once(repo, paths, opts) {
                    Ok(report) if report.should_continue_until_empty() => {
                        force_drain = true;
                        was_idle = false;
                        last_fp = None;
                        continue;
                    }
                    Ok(_) => {
                        force_drain = false;
                    }
                    Err(_) => {
                        force_drain = true;
                    }
                }
            }
        }

        // Clear self-generated events before recording the idle snapshot so external writes
        // arriving after `drain_pending()` stay buffered in kqueue for `wait()`.
        if let Some(ref mut w) = dir_watcher {
            w.drain_pending();
        }
        let paused_now = paths.is_paused();
        was_idle = !paused_now && queue_is_idle(paths);
        last_fp = Some(idle_fingerprint(
            paths,
            repo.common_dir(),
            &ref_prefix,
            &target_branch,
        ));

        let timeout = next_idle_timeout(paths, poll, remote_sync, was_idle, paused_now, now_unix());
        let outcome = match dir_watcher {
            Some(ref mut w) => w.wait(timeout),
            None => {
                std::thread::sleep(timeout);
                WaitOutcome::TimedOut
            }
        };
        if outcome == WaitOutcome::Changed {
            force_drain = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    use tempfile::TempDir;

    #[cfg(target_os = "macos")]
    #[test]
    fn kqueue_dir_watcher_wakes_immediately_on_file_write() {
        let tmp = TempDir::new().unwrap();
        let watch_dir = tmp.path().join("mq");
        let mut w = watcher::DirWatcher::new(&watch_dir).unwrap();
        w.drain_pending();

        let target = watch_dir.join("state.json");
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(15));
            std::fs::write(&target, b"{\"items\":[]}").unwrap();
        });

        let start = Instant::now();
        let outcome = w.wait(Duration::from_secs(5));
        let elapsed = start.elapsed();
        handle.join().unwrap();

        assert_eq!(outcome, WaitOutcome::Changed);
        assert!(
            elapsed < Duration::from_millis(100),
            "expected kqueue wake in < 100ms, took {:?}",
            elapsed
        );
    }

    #[test]
    fn dir_watcher_times_out_cleanly_without_busy_spinning() {
        let tmp = TempDir::new().unwrap();
        let watch_dir = tmp.path().join("mq");
        let mut w = watcher::DirWatcher::new(&watch_dir).unwrap();
        w.drain_pending();

        let start = Instant::now();
        let outcome = w.wait(Duration::from_millis(50));
        let elapsed = start.elapsed();

        assert_eq!(outcome, WaitOutcome::TimedOut);
        assert!(
            elapsed >= Duration::from_millis(40),
            "watcher returned too early ({:?}), possible busy-spin",
            elapsed
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "watcher overslept timeout ({:?})",
            elapsed
        );
    }

    #[test]
    fn idle_fingerprint_stable_when_unchanged_and_detects_mutations() {
        let tmp = TempDir::new().unwrap();
        let common_dir = tmp.path();
        let paths = MqPaths::from_common_dir(common_dir);
        paths.ensure_dirs().unwrap();
        std::fs::create_dir_all(common_dir.join("refs/heads")).unwrap();
        std::fs::create_dir_all(common_dir.join("refs/mq/items")).unwrap();
        std::fs::write(&paths.state_file, b"{\"items\":[]}").unwrap();
        std::fs::write(common_dir.join("refs/heads/main"), b"0000000000000000\n").unwrap();

        let fp1 = idle_fingerprint(&paths, common_dir, "refs/mq/items/", "main");
        let fp2 = idle_fingerprint(&paths, common_dir, "refs/mq/items/", "main");
        assert_eq!(fp1, fp2, "fingerprint must be stable when nothing changed");

        // Mutating state.json changes the fingerprint.
        std::fs::write(&paths.state_file, b"{\"items\":[{\"id\":\"1\"}]}").unwrap();
        let fp3 = idle_fingerprint(&paths, common_dir, "refs/mq/items/", "main");
        assert_ne!(fp2, fp3, "fingerprint must detect state.json changes");

        // Mutating target branch ref changes the fingerprint.
        std::fs::write(
            common_dir.join("refs/heads/main"),
            b"1111111111111111111111111111111111111111\n",
        )
        .unwrap();
        let fp4 = idle_fingerprint(&paths, common_dir, "refs/mq/items/", "main");
        assert_ne!(fp3, fp4, "fingerprint must detect target ref changes");

        // Creating a paused sentinel changes the fingerprint.
        paths.set_paused(true).unwrap();
        let fp5 = idle_fingerprint(&paths, common_dir, "refs/mq/items/", "main");
        assert_ne!(fp4, fp5, "fingerprint must detect paused sentinel changes");
    }

    #[test]
    fn has_lease_near_expiry_detects_expiring_active_lease() {
        let tmp = TempDir::new().unwrap();
        let paths = MqPaths::from_common_dir(tmp.path());
        paths.ensure_dirs().unwrap();

        let now = 1_700_000_000u64;
        assert!(!has_lease_near_expiry(&paths, now, 5));

        let lease = wt::WorktreeLease {
            name: "demo".into(),
            path: tmp.path().join("wt").display().to_string(),
            branch: "wt/demo".into(),
            state: wt::LeaseState::Active,
            landed: false,
            archived: false,
            from: Vec::new(),
            deps: Vec::new(),
            locks: Vec::new(),
            owner: None,
            session: None,
            origin_session: None,
            pid: Some(std::process::id()),
            pid_start: None,
            generation: 1,
            created_at: now - 100,
            updated_at: now - 10,
            expires_at: now + 120,
            submitted_item_id: None,
            submitted_sha: None,
            failure_id: None,
            archive_ref: None,
            slot: None,
            alias_path: None,
            meta: wt::LeaseMeta::default(),
        };
        wt::lease::save_lease_unlocked(&paths, &lease).unwrap();
        assert!(
            !has_lease_near_expiry(&paths, now, 5),
            "active lease with 120s remaining should not be near expiry"
        );
        assert!(
            has_lease_near_expiry(&paths, now + 116, 5),
            "active lease within 5s margin should trigger expiry check"
        );
    }
}
