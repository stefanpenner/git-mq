//! Shared event-driven directory watcher (`kqueue` `EVFILT_VNODE` on macOS,
//! bounded polling fallback on other platforms).
//!
//! Callers MUST preserve **arm-before-read** ordering so no wakeup is lost:
//! 1. Call [`DirWatcher::drain_pending`] BEFORE reading `state.json` / leases.
//! 2. Read state and decide whether to continue waiting.
//! 3. Call [`DirWatcher::wait_or_poll`] (or [`DirWatcher::wait`]).

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitOutcome {
    Changed,
    TimedOut,
}

#[cfg(target_os = "macos")]
mod imp {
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

    struct WatchedDir {
        path: PathBuf,
        fd: libc::c_int,
    }

    /// RAII macOS `kqueue` multi-directory watcher (`EVFILT_VNODE`).
    /// Always closes all watched directory fds and `kq_fd` on drop.
    pub struct DirWatcher {
        kq_fd: libc::c_int,
        entries: Vec<WatchedDir>,
    }

    impl DirWatcher {
        /// Create a watcher for a single directory, creating it if missing.
        pub fn new(dir: &Path) -> std::io::Result<Self> {
            std::fs::create_dir_all(dir)?;
            Self::new_dirs(&[dir])
        }

        /// Create a watcher for multiple directories on a single `kqueue` fd.
        ///
        /// Duplicate paths are ignored. Missing directories are skipped without error
        /// and will be opportunistically registered on later [`drain_pending`] calls
        /// once they appear.
        pub fn new_dirs(dirs: &[&Path]) -> std::io::Result<Self> {
            let kq_fd = unsafe { libc::kqueue() };
            if kq_fd < 0 {
                return Err(std::io::Error::last_os_error());
            }
            // Prevent child processes (git, gates) from inheriting the kqueue fd.
            unsafe {
                libc::fcntl(kq_fd, libc::F_SETFD, libc::FD_CLOEXEC);
            }

            let mut entries = Vec::with_capacity(dirs.len());
            for dir in dirs {
                let pb = dir.to_path_buf();
                if entries.iter().any(|e: &WatchedDir| e.path == pb) {
                    continue;
                }
                entries.push(WatchedDir { path: pb, fd: -1 });
            }

            let mut watcher = Self { kq_fd, entries };
            watcher.try_register_missing();
            Ok(watcher)
        }

        fn register_entry(&mut self, idx: usize) -> std::io::Result<()> {
            let old_fd = self.entries[idx].fd;
            if old_fd >= 0 {
                unsafe {
                    libc::close(old_fd);
                }
                self.entries[idx].fd = -1;
            }
            if !self.entries[idx].path.exists() {
                return Ok(());
            }
            let c_path = CString::new(self.entries[idx].path.as_os_str().as_bytes()).map_err(
                |_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "path contains NUL"),
            )?;
            let dir_fd = unsafe { libc::open(c_path.as_ptr(), libc::O_EVTONLY | libc::O_CLOEXEC) };
            if dir_fd < 0 {
                return Err(std::io::Error::last_os_error());
            }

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
                let err = std::io::Error::last_os_error();
                unsafe {
                    libc::close(dir_fd);
                }
                return Err(err);
            }
            self.entries[idx].fd = dir_fd;
            Ok(())
        }

        fn try_register_missing(&mut self) {
            for idx in 0..self.entries.len() {
                if self.entries[idx].fd < 0 && self.entries[idx].path.exists() {
                    let _ = self.register_entry(idx);
                }
            }
        }

        fn reregister_ident(&mut self, ident: libc::uintptr_t) {
            if let Some(idx) = self
                .entries
                .iter()
                .position(|e| e.fd >= 0 && e.fd as libc::uintptr_t == ident)
            {
                let _ = self.register_entry(idx);
            }
        }

        pub fn has_active_watch(&self) -> bool {
            self.entries.iter().any(|e| e.fd >= 0)
        }

        /// Non-blocking drain of any already-queued vnode events (e.g. from our own writes),
        /// and opportunistic registration of any watched directories that now exist.
        pub fn drain_pending(&mut self) {
            self.try_register_missing();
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
                    self.reregister_ident(ev.ident);
                }
            }
        }

        /// Block in `kevent` up to `timeout`, returning [`WaitOutcome::Changed`] on vnode activity.
        pub fn wait(&mut self, timeout: Duration) -> WaitOutcome {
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
                        self.reregister_ident(ev.ident);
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

        /// Wait for a directory change up to `max_wait` via `kevent` (falling back to
        /// `max_wait.min(poll_fallback)` only if no watched directories currently exist).
        pub fn wait_or_poll(&mut self, max_wait: Duration, poll_fallback: Duration) -> WaitOutcome {
            if !self.has_active_watch() {
                std::thread::sleep(max_wait.min(poll_fallback));
                return WaitOutcome::TimedOut;
            }
            self.wait(max_wait)
        }
    }

    impl Drop for DirWatcher {
        fn drop(&mut self) {
            for entry in &mut self.entries {
                if entry.fd >= 0 {
                    unsafe {
                        libc::close(entry.fd);
                    }
                    entry.fd = -1;
                }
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
mod imp {
    use super::WaitOutcome;
    use std::path::Path;
    use std::time::Duration;

    pub struct DirWatcher;

    impl DirWatcher {
        pub fn new(dir: &Path) -> std::io::Result<Self> {
            std::fs::create_dir_all(dir)?;
            Ok(Self)
        }

        pub fn new_dirs(_dirs: &[&Path]) -> std::io::Result<Self> {
            Ok(Self)
        }

        pub fn has_active_watch(&self) -> bool {
            false
        }

        pub fn drain_pending(&mut self) {}

        pub fn wait(&mut self, timeout: Duration) -> WaitOutcome {
            std::thread::sleep(timeout);
            WaitOutcome::TimedOut
        }

        pub fn wait_or_poll(&mut self, max_wait: Duration, poll_fallback: Duration) -> WaitOutcome {
            std::thread::sleep(max_wait.min(poll_fallback));
            WaitOutcome::TimedOut
        }
    }
}

pub use imp::DirWatcher;

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};
    use tempfile::TempDir;

    #[cfg(target_os = "macos")]
    #[test]
    fn kqueue_dir_watcher_wakes_immediately_on_file_write() {
        let tmp = TempDir::new().unwrap();
        let watch_dir = tmp.path().join("mq");
        let mut w = DirWatcher::new(&watch_dir).unwrap();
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

    #[cfg(target_os = "macos")]
    #[test]
    fn multi_dir_watcher_wakes_on_second_watched_dir() {
        let tmp = TempDir::new().unwrap();
        let root_dir = tmp.path().join("mq");
        let leases_dir = root_dir.join("leases");
        std::fs::create_dir_all(&leases_dir).unwrap();

        let mut w = DirWatcher::new_dirs(&[&root_dir, &leases_dir, &root_dir]).unwrap();
        w.drain_pending();

        let lease_file = leases_dir.join("wt-demo.json");
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(15));
            std::fs::write(&lease_file, b"{\"name\":\"wt-demo\"}").unwrap();
        });

        let start = Instant::now();
        let outcome = w.wait_or_poll(Duration::from_secs(5), Duration::from_millis(250));
        let elapsed = start.elapsed();
        handle.join().unwrap();

        assert_eq!(outcome, WaitOutcome::Changed);
        assert!(
            elapsed < Duration::from_millis(100),
            "expected multi-dir kqueue wake in < 100ms, took {:?}",
            elapsed
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn arm_before_read_catches_write_between_drain_and_wait() {
        let tmp = TempDir::new().unwrap();
        let root_dir = tmp.path().join("mq");
        let leases_dir = root_dir.join("leases");
        std::fs::create_dir_all(&leases_dir).unwrap();

        let mut w = DirWatcher::new_dirs(&[&root_dir, &leases_dir]).unwrap();
        // Arm BEFORE reading state.
        w.drain_pending();

        // Simulate a concurrent write landing after drain_pending() and before wait().
        std::fs::write(leases_dir.join("race.json"), b"{}").unwrap();

        let start = Instant::now();
        let outcome = w.wait(Duration::from_secs(5));
        let elapsed = start.elapsed();

        assert_eq!(outcome, WaitOutcome::Changed);
        assert!(
            elapsed < Duration::from_millis(100),
            "expected immediate wake for buffered event, took {:?}",
            elapsed
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn missing_subdir_does_not_fail_and_registers_once_created() {
        let tmp = TempDir::new().unwrap();
        let root_dir = tmp.path().join("mq");
        let leases_dir = root_dir.join("leases");
        std::fs::create_dir_all(&root_dir).unwrap();

        // leases_dir does not exist yet — must not fail.
        let mut w = DirWatcher::new_dirs(&[&root_dir, &leases_dir]).unwrap();
        w.drain_pending();

        // Creating leases_dir triggers root_dir, and subsequent drain_pending registers leases_dir.
        std::fs::create_dir_all(&leases_dir).unwrap();
        assert_eq!(w.wait(Duration::from_secs(1)), WaitOutcome::Changed);
        w.drain_pending();

        let lease_file = leases_dir.join("late.json");
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(15));
            std::fs::write(&lease_file, b"{}").unwrap();
        });

        let start = Instant::now();
        let outcome = w.wait(Duration::from_secs(5));
        let elapsed = start.elapsed();
        handle.join().unwrap();

        assert_eq!(outcome, WaitOutcome::Changed);
        assert!(
            elapsed < Duration::from_millis(100),
            "expected wake on newly-created subdir in < 100ms, took {:?}",
            elapsed
        );
    }

    #[test]
    fn dir_watcher_times_out_cleanly_without_busy_spinning() {
        let tmp = TempDir::new().unwrap();
        let watch_dir = tmp.path().join("mq");
        let mut w = DirWatcher::new(&watch_dir).unwrap();
        w.drain_pending();

        let start = Instant::now();
        let outcome = w.wait_or_poll(Duration::from_millis(50), Duration::from_millis(50));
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

    #[cfg(target_os = "macos")]
    #[test]
    fn per_item_wake_bell_isolates_unrelated_writes_and_wakes_on_in_place_ring() {
        use std::io::Write;

        let tmp = TempDir::new().unwrap();
        let mq_dir = tmp.path().join("mq");
        let wake_dir = mq_dir.join("wake");
        std::fs::create_dir_all(&wake_dir).unwrap();

        let bell_a = wake_dir.join("task-a");
        let bell_b = wake_dir.join("task-b");
        let ledger = mq_dir.join("ledger.log");
        std::fs::write(&bell_a, b"{\"phase\":\"queued\"}").unwrap();

        let mut w = DirWatcher::new_dirs(&[bell_a.as_path()]).unwrap();
        assert!(w.has_active_watch());
        w.drain_pending();

        // Unrelated writes to ledger.log and wake/task-b must NOT wake task-a's watcher.
        std::fs::write(&ledger, b"unrelated ledger append").unwrap();
        std::fs::write(&bell_b, b"{\"phase\":\"landed\"}").unwrap();
        assert_eq!(
            w.wait(Duration::from_millis(60)),
            WaitOutcome::TimedOut,
            "unrelated ledger.log / wake/task-b writes must not cause spurious wakeups"
        );

        // In-place ring on wake/task-a must wake immediately (buffered by kqueue) without changing inode.
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&bell_a)
            .unwrap();
        f.write_all(b"{\"phase\":\"landed\"}").unwrap();

        let start = Instant::now();
        let outcome = w.wait(Duration::from_secs(5));
        let elapsed = start.elapsed();

        assert_eq!(outcome, WaitOutcome::Changed);
        assert!(
            elapsed < Duration::from_millis(50),
            "expected buffered in-place wake in < 50ms, took {:?}",
            elapsed
        );
        assert!(w.has_active_watch(), "in-place ring preserves watched inode");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn per_item_wake_bell_wakes_immediately_when_pruned() {
        let tmp = TempDir::new().unwrap();
        let wake_dir = tmp.path().join("wake");
        std::fs::create_dir_all(&wake_dir).unwrap();
        let bell_a = wake_dir.join("task-a");
        std::fs::write(&bell_a, b"{}").unwrap();

        let mut w = DirWatcher::new_dirs(&[bell_a.as_path()]).unwrap();
        assert!(w.has_active_watch());
        w.drain_pending();

        std::fs::remove_file(&bell_a).unwrap();

        let start = Instant::now();
        let outcome = w.wait(Duration::from_secs(5));
        let elapsed = start.elapsed();

        assert_eq!(outcome, WaitOutcome::Changed);
        assert!(
            elapsed < Duration::from_millis(50),
            "expected buffered prune delete wake in < 50ms, took {:?}",
            elapsed
        );
        assert!(
            !w.has_active_watch(),
            "after unlink, watcher drops stale fd until recreated"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn ledger_log_watcher_wakes_immediately_on_append_and_survives_compaction_rename() {
        use std::io::Write;

        let tmp = TempDir::new().unwrap();
        let mq_dir = tmp.path().join("mq");
        std::fs::create_dir_all(&mq_dir).unwrap();
        let ledger = mq_dir.join("ledger.log");
        std::fs::write(&ledger, b"snap1").unwrap();

        let mut w = DirWatcher::new_dirs(&[ledger.as_path(), mq_dir.as_path()]).unwrap();
        w.drain_pending();

        // Pure append to ledger.log modifies the file vnode (not mq_dir) and must wake immediately.
        let mut f = std::fs::OpenOptions::new().append(true).open(&ledger).unwrap();
        f.write_all(b"delta1").unwrap();
        drop(f);
        assert_eq!(w.wait(Duration::from_millis(50)), WaitOutcome::Changed);
        w.drain_pending();

        // Atomic compaction rename swaps ledger.log's inode and must re-register seamlessly.
        let tmp_log = mq_dir.join("ledger.log.tmp");
        std::fs::write(&tmp_log, b"snap2").unwrap();
        std::fs::rename(&tmp_log, &ledger).unwrap();
        assert_eq!(w.wait(Duration::from_millis(50)), WaitOutcome::Changed);
        w.drain_pending();

        // Subsequent append on the NEW inode must also wake immediately.
        let mut f2 = std::fs::OpenOptions::new().append(true).open(&ledger).unwrap();
        f2.write_all(b"delta2").unwrap();
        drop(f2);
        assert_eq!(w.wait(Duration::from_millis(50)), WaitOutcome::Changed);
    }
}
