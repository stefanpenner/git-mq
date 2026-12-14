use anyhow::{Context, Result};
use fs2::FileExt;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Standard filesystem paths under `<git-common-dir>/mq/`.
#[derive(Debug, Clone)]
pub struct MqPaths {
    pub root: PathBuf,
    pub state_file: PathBuf,
    pub state_lock_file: PathBuf,
    pub events_file: PathBuf,
    pub lock_file: PathBuf,
    pub paused_file: PathBuf,
    pub default_worktree: PathBuf,
    pub logs_dir: PathBuf,
    pub current_log: PathBuf,
    pub failures_dir: PathBuf,
    pub leases_dir: PathBuf,
    pub snapshots_dir: PathBuf,
}

impl MqPaths {
    pub fn from_common_dir(common_dir: &Path) -> Self {
        let root = common_dir.join("mq");
        let logs_dir = root.join("logs");
        let failures_dir = root.join("failures");
        let leases_dir = root.join("leases");
        let snapshots_dir = root.join("snapshots");
        Self {
            state_file: root.join("state.json"),
            state_lock_file: root.join("state.lock"),
            events_file: root.join("events.jsonl"),
            lock_file: root.join("drain.lock"),
            paused_file: root.join("paused"),
            default_worktree: root.join("worktree"),
            current_log: logs_dir.join("current.log"),
            logs_dir,
            failures_dir,
            leases_dir,
            snapshots_dir,
            root,
        }
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        fs::create_dir_all(&self.root)?;
        fs::create_dir_all(&self.logs_dir)?;
        fs::create_dir_all(&self.failures_dir)?;
        fs::create_dir_all(&self.snapshots_dir)?;
        Ok(())
    }

    pub fn is_paused(&self) -> bool {
        self.paused_file.exists()
    }

    pub fn set_paused(&self, paused: bool) -> Result<()> {
        self.ensure_dirs()?;
        if paused {
            fs::write(&self.paused_file, b"paused\n")?;
        } else if self.paused_file.exists() {
            fs::remove_file(&self.paused_file)?;
        }
        Ok(())
    }

    pub fn failure_path(&self, item_id: &str) -> PathBuf {
        let safe: String = item_id
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
            .collect();
        self.failures_dir.join(format!("{safe}.json"))
    }

    pub fn lease_path(&self, name: &str) -> PathBuf {
        self.leases_dir.join(format!("{name}.json"))
    }
}

/// Exclusive OS kernel `flock` guard. Automatically released by the kernel even on `SIGKILL`.
pub struct DrainLock {
    file: File,
}

impl DrainLock {
    pub fn try_acquire(paths: &MqPaths) -> Result<Option<Self>> {
        paths.ensure_dirs()?;
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&paths.lock_file)
            .with_context(|| format!("failed to open lock file {}", paths.lock_file.display()))?;
        match file.try_lock_exclusive() {
            Ok(()) => {
                let _ = file.set_len(0);
                let _ = writeln!(file, "{}", std::process::id());
                let _ = file.flush();
                Ok(Some(Self { file }))
            }
            Err(_) => Ok(None),
        }
    }

    pub fn acquire_blocking(paths: &MqPaths) -> Result<Self> {
        paths.ensure_dirs()?;
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&paths.lock_file)
            .with_context(|| format!("failed to open lock file {}", paths.lock_file.display()))?;
        file.lock_exclusive()
            .with_context(|| format!("failed to lock {}", paths.lock_file.display()))?;
        let _ = file.set_len(0);
        let _ = writeln!(file, "{}", std::process::id());
        let _ = file.flush();
        Ok(Self { file })
    }

    /// Non-blocking probe: returns `true` iff `drain.lock` is currently held by a live process.
    /// Never creates `drain.lock` and never leaves a lock held behind.
    pub fn is_held(paths: &MqPaths) -> bool {
        if !paths.lock_file.exists() {
            return false;
        }
        let Ok(file) = OpenOptions::new().read(true).write(true).open(&paths.lock_file) else {
            return false;
        };
        match file.try_lock_exclusive() {
            Ok(()) => {
                let _ = file.unlock();
                false
            }
            Err(_) => true,
        }
    }
}

impl Drop for DrainLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

/// Fine-grained, microsecond-lived OS kernel `flock` protecting atomic read-modify-write
/// updates to `state.json`. Never held across builds, tests, or network I/O so control-plane
/// operations (`submit`, `pause`, `cancel`, `retry`) stay non-blocking during active drains.
pub struct StateLock {
    file: File,
}

impl StateLock {
    pub fn acquire_blocking(paths: &MqPaths) -> Result<Self> {
        paths.ensure_dirs()?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&paths.state_lock_file)
            .with_context(|| {
                format!("failed to open state lock file {}", paths.state_lock_file.display())
            })?;
        file.lock_exclusive()
            .with_context(|| format!("failed to lock {}", paths.state_lock_file.display()))?;
        Ok(Self { file })
    }
}

impl Drop for StateLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

/// Atomically write bytes to `dest` via a unique sibling temp file + rename.
pub fn write_atomic(dest: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dest.with_extension(format!("tmp.{}.{seq}", std::process::id()));
    {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, dest)?;
    Ok(())
}

/// Ensure parent directory exists and write `bytes` directly to `dest`.
pub fn write_file_ensuring_dir(dest: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(dest, bytes)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn drain_lock_is_held_reflects_live_lock_without_leaking() {
        let tmp = TempDir::new().unwrap();
        let paths = MqPaths::from_common_dir(tmp.path());
        assert!(!DrainLock::is_held(&paths));
        assert!(!paths.lock_file.exists(), "is_held must not create drain.lock");

        let guard = DrainLock::try_acquire(&paths).unwrap().expect("acquired");
        assert!(DrainLock::is_held(&paths), "must report held while guard is live");
        drop(guard);
        assert!(!DrainLock::is_held(&paths), "must report free after drop");

        // Second probe confirms previous probe did not leave lock held.
        let guard2 = DrainLock::try_acquire(&paths).unwrap();
        assert!(guard2.is_some());
    }
}
