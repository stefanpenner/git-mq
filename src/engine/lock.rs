use anyhow::{Context, Result};
use fs2::FileExt;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Default number of per-candidate writable analysis-cache directories retained under
/// `<git-common-dir>/mq/analysis-cache/candidates/`.
pub const DEFAULT_MAX_ANALYSIS_CACHE_CANDIDATES: usize = 50;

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
    pub speculative_worktree: PathBuf,
    pub logs_dir: PathBuf,
    pub current_log: PathBuf,
    pub failures_dir: PathBuf,
    pub leases_dir: PathBuf,
    pub analysis_cache_dir: PathBuf,
}

impl MqPaths {
    pub fn from_common_dir(common_dir: &Path) -> Self {
        let root = common_dir.join("mq");
        let logs_dir = root.join("logs");
        let failures_dir = root.join("failures");
        let leases_dir = root.join("leases");
        let analysis_cache_dir = root.join("analysis-cache");
        Self {
            state_file: root.join("state.json"),
            state_lock_file: root.join("state.lock"),
            events_file: root.join("events.jsonl"),
            lock_file: root.join("drain.lock"),
            paused_file: root.join("paused"),
            default_worktree: root.join("worktree"),
            speculative_worktree: root.join("speculative-worktree"),
            current_log: logs_dir.join("current.log"),
            logs_dir,
            failures_dir,
            leases_dir,
            analysis_cache_dir,
            root,
        }
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        fs::create_dir_all(&self.root)?;
        fs::create_dir_all(&self.logs_dir)?;
        fs::create_dir_all(&self.failures_dir)?;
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

    /// Target-branch-scoped shared analysis-cache base directory:
    /// `<git-common-dir>/mq/analysis-cache/base/<sanitized_target_branch>`. Isolates distinct
    /// target branches (e.g. `main` vs `release/v1`) into separate trust domains.
    pub fn analysis_cache_base_dir_for(&self, target_branch: &str) -> PathBuf {
        let safe: String = target_branch
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let leaf = if safe.is_empty() || safe == "." || safe == ".." {
            "merged"
        } else {
            safe.as_str()
        };
        self.analysis_cache_dir.join("base").join(leaf)
    }

    /// Optional per-candidate writable upper analysis-cache directory, pruned automatically by
    /// `prune_analysis_cache_candidates`: `<git-common-dir>/mq/analysis-cache/candidates/<sha>`.
    pub fn analysis_cache_local_dir(&self, sha: &str) -> PathBuf {
        self.analysis_cache_dir.join("candidates").join(sha)
    }

    /// Prune `<git-common-dir>/mq/analysis-cache/candidates/` to keep at most `max_keep` most
    /// recently modified per-candidate directories. Never touches `analysis-cache/base/`.
    pub fn prune_analysis_cache_candidates(&self, max_keep: usize) -> Result<usize> {
        let candidates_dir = self.analysis_cache_dir.join("candidates");
        if !candidates_dir.is_dir() {
            return Ok(0);
        }
        let mut entries: Vec<(std::time::SystemTime, String, PathBuf)> = Vec::new();
        for entry in fs::read_dir(&candidates_dir)? {
            let entry = entry?;
            let path = entry.path();
            let meta = match entry.metadata() {
                Ok(m) => m,
                Err(_) => continue,
            };
            if !meta.is_dir() {
                continue;
            }
            let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
            let name = entry.file_name().to_string_lossy().into_owned();
            entries.push((mtime, name, path));
        }
        if entries.len() <= max_keep {
            return Ok(0);
        }
        entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
        let mut removed = 0;
        for (_, _, path) in entries.into_iter().skip(max_keep) {
            if fs::remove_dir_all(&path).is_ok() {
                removed += 1;
            }
        }
        Ok(removed)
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

    #[test]
    fn analysis_cache_paths_isolate_base_from_candidates_and_prune_candidates() {
        let tmp = TempDir::new().unwrap();
        let paths = MqPaths::from_common_dir(tmp.path());

        let base_main = paths.analysis_cache_base_dir_for("main");
        let base_rel = paths.analysis_cache_base_dir_for("release/v1");
        assert_ne!(base_main, base_rel);
        assert!(base_main.ends_with("analysis-cache/base/main"));
        assert!(base_rel.ends_with("analysis-cache/base/release_v1"));

        fs::create_dir_all(&base_main).unwrap();
        fs::write(base_main.join("keep"), b"ok").unwrap();
        for i in 1..=5 {
            let dir = paths.analysis_cache_local_dir(&format!("sha_{i:02}"));
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("delta"), b"x").unwrap();
            std::thread::sleep(std::time::Duration::from_millis(15));
        }
        let removed = paths.prune_analysis_cache_candidates(2).unwrap();
        assert_eq!(removed, 3);
        assert!(!paths.analysis_cache_local_dir("sha_01").exists());
        assert!(!paths.analysis_cache_local_dir("sha_03").exists());
        assert!(paths.analysis_cache_local_dir("sha_04").is_dir());
        assert!(paths.analysis_cache_local_dir("sha_05").is_dir());
        assert!(base_main.join("keep").is_file(), "pruning candidates must never touch base/");
    }
}
