//! Dedicated background worker thread for `git mq ui`.
//!
//! Keeps 100% of `git` subprocesses (`load_state`, `wt_dag`, `git status` across
//! worktrees, `git show` commit/diff lookups) and filesystem scans (`flywheel`,
//! `activity.jsonl`) off the UI thread so arrow-key navigation, mouse clicks,
//! and hover effects stay sub-millisecond even on large monorepos.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::core::state::{ItemState, QueueState};
use crate::engine::git::GitRepo;
use crate::engine::lock::MqPaths;
use crate::engine::store::load_state;
use crate::engine::wt::{self, DagReport, LeaseState};

use super::activity;
use super::swimlanes::{load_flywheel_snapshot, FlywheelSnapshot};
use super::{ExtraKind, ExtraWorktree};

const ACTIVE_REFRESH_INTERVAL: Duration = Duration::from_millis(500);
const IDLE_REFRESH_INTERVAL: Duration = Duration::from_millis(1500);
const ACTIVE_EXTRAS_INTERVAL: Duration = Duration::from_secs(5);
const IDLE_EXTRAS_INTERVAL: Duration = Duration::from_secs(15);

/// Lightweight stat-only fingerprint of git-mq metadata paths (~15µs, zero forks).
/// When the queue is idle and this fingerprint hasn't changed, the worker skips
/// `load_state`, `wt_dag`, and `flywheel` scans completely.
pub(super) fn state_fingerprint(paths: &MqPaths, repo: &GitRepo) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    use std::time::UNIX_EPOCH;

    let mut h = DefaultHasher::new();
    let probe = [
        paths.ledger_log.as_path(),
        paths.state_file.as_path(),
        paths.events_file.as_path(),
        paths.paused_file.as_path(),
        paths.leases_dir.as_path(),
        paths.failures_dir.as_path(),
    ];
    for p in probe {
        if let Ok(meta) = std::fs::metadata(p) {
            meta.len().hash(&mut h);
            if let Ok(mt) = meta.modified() {
                if let Ok(d) = mt.duration_since(UNIX_EPOCH) {
                    d.as_nanos().hash(&mut h);
                }
            }
        } else {
            0u8.hash(&mut h);
        }
    }
    for p in [
        repo.common_dir().join("worktrees"),
        repo.root().join("local/flywheel"),
    ] {
        if let Ok(meta) = std::fs::metadata(&p) {
            if let Ok(mt) = meta.modified() {
                if let Ok(d) = mt.duration_since(UNIX_EPOCH) {
                    d.as_nanos().hash(&mut h);
                }
            }
        } else {
            0u8.hash(&mut h);
        }
    }
    h.finish()
}

pub(super) fn adaptive_intervals(is_active: bool) -> (Duration, Duration) {
    if is_active {
        (ACTIVE_REFRESH_INTERVAL, ACTIVE_EXTRAS_INTERVAL)
    } else {
        (IDLE_REFRESH_INTERVAL, IDLE_EXTRAS_INTERVAL)
    }
}

pub(super) enum BgRequest {
    RefreshNow,
    Inspect { rev: String, need_diff: bool },
    Activity { name: String, path: PathBuf },
}

pub(super) struct BgSnapshot {
    pub queue: QueueState,
    pub dag: DagReport,
    pub flywheel: FlywheelSnapshot,
    pub blocked: Vec<(String, String)>,
    pub extras: Option<Vec<ExtraWorktree>>,
    pub lease_dirty: Option<HashMap<String, usize>>,
}

pub(super) enum BgUpdate {
    Snapshot(Box<BgSnapshot>),
    Inspector {
        rev: String,
        commit: Option<(Option<String>, String)>,
        diff: Option<String>,
    },
    Activity {
        name: String,
        activity: Option<activity::Activity>,
    },
}

#[derive(Default)]
struct Pending {
    force_refresh: bool,
    inspect: Option<(String, bool)>,
    activity: Option<(String, PathBuf)>,
}

pub(super) struct BgWorker {
    pending: Arc<Mutex<Pending>>,
    wake_tx: Option<SyncSender<()>>,
    upd_rx: Receiver<BgUpdate>,
    handle: Option<JoinHandle<()>>,
}

impl BgWorker {
    pub fn spawn(repo: GitRepo, paths: MqPaths, target_branch: String, batch_size: usize) -> Self {
        let pending = Arc::new(Mutex::new(Pending::default()));
        let requests = Arc::clone(&pending);
        let (wake_tx, wake_rx) = mpsc::sync_channel(1);
        // Backpressure only the worker. Dropping upd_rx releases a blocked send.
        let (upd_tx, upd_rx) = mpsc::sync_channel(1);

        let handle = thread::Builder::new()
            .name("git-mq-ui-bg".into())
            .spawn(move || {
                worker_loop(
                    repo,
                    paths,
                    target_branch,
                    batch_size,
                    requests,
                    wake_rx,
                    upd_tx,
                );
            })
            .ok();

        Self {
            pending,
            wake_tx: Some(wake_tx),
            upd_rx,
            handle,
        }
    }

    pub fn send(&self, req: BgRequest) {
        {
            let Ok(mut pending) = self.pending.lock() else {
                return;
            };
            match req {
                BgRequest::RefreshNow => pending.force_refresh = true,
                BgRequest::Inspect { rev, need_diff } => pending.inspect = Some((rev, need_diff)),
                BgRequest::Activity { name, path } => pending.activity = Some((name, path)),
            }
        }
        // A full channel already has a wake queued for the latest requests.
        if let Some(tx) = &self.wake_tx {
            let _ = tx.try_send(());
        }
    }

    pub fn try_recv(&self) -> Option<BgUpdate> {
        self.upd_rx.try_recv().ok()
    }
}

impl Drop for BgWorker {
    fn drop(&mut self) {
        // Closing the request channel signals the worker thread to exit promptly.
        self.wake_tx.take();
        // Detach rather than blocking UI exit if a slow git status is mid-flight.
        let _ = self.handle.take();
    }
}

fn worker_loop(
    repo: GitRepo,
    paths: MqPaths,
    target_branch: String,
    batch_size: usize,
    requests: Arc<Mutex<Pending>>,
    wake_rx: Receiver<()>,
    upd_tx: SyncSender<BgUpdate>,
) {
    let mut is_active = true;
    let mut last_refresh = Instant::now() - ACTIVE_REFRESH_INTERVAL;
    let mut last_extras = Instant::now() - ACTIVE_EXTRAS_INTERVAL;
    let mut last_fingerprint: Option<u64> = None;

    loop {
        let (refresh_interval, extras_interval) = adaptive_intervals(is_active);
        let wait = refresh_interval.saturating_sub(last_refresh.elapsed());
        if let Err(RecvTimeoutError::Disconnected) = wake_rx.recv_timeout(wait) {
            break;
        }
        let Pending {
            force_refresh,
            inspect,
            activity,
        } = {
            let Ok(mut pending) = requests.lock() else {
                break;
            };
            std::mem::take(&mut *pending)
        };

        if let Some((rev, need_diff)) = inspect {
            let commit = Some(repo.commit_title_and_body(&rev));
            let diff = if need_diff {
                Some(
                    repo.show_diff_summary(&rev)
                        .unwrap_or_else(|e| format!("unable to load diff: {e}")),
                )
            } else {
                None
            };
            if upd_tx
                .send(BgUpdate::Inspector { rev, commit, diff })
                .is_err()
            {
                break;
            }
        }

        if let Some((name, path)) = activity {
            let act = activity::load(&path);
            if upd_tx
                .send(BgUpdate::Activity {
                    name,
                    activity: act,
                })
                .is_err()
            {
                break;
            }
        }

        let extras_due = force_refresh || last_extras.elapsed() >= extras_interval;
        if force_refresh || extras_due || last_refresh.elapsed() >= refresh_interval {
            let fp = state_fingerprint(&paths, &repo);
            let unchanged = last_fingerprint == Some(fp);
            // When idle and nothing in metadata changed (and no dirty rescan is due),
            // do zero git subprocesses and zero channel/UI redraws!
            if !force_refresh && !extras_due && !is_active && unchanged {
                last_refresh = Instant::now();
                continue;
            }

            let queue = load_state(&paths, &repo, &target_branch, "", batch_size);
            let dag = wt::wt_dag(&repo, &paths).unwrap_or_default();
            let flywheel = load_flywheel_snapshot(repo.root());
            is_active = queue.active_batch.is_some()
                || queue
                    .items
                    .iter()
                    .any(|i| matches!(i.state, ItemState::Queued | ItemState::Testing));
            let blocked = if queue.items.iter().any(|i| i.state == ItemState::Queued) {
                crate::engine::claim::blocked_items(&paths, &queue)
            } else {
                Vec::new()
            };
            let (extras, lease_dirty) = if extras_due {
                let e = load_extra_worktrees_parallel(&repo, &dag);
                let d = load_lease_dirty_parallel(&dag);
                last_extras = Instant::now();
                (Some(e), Some(d))
            } else {
                (None, None)
            };
            last_fingerprint = Some(fp);
            last_refresh = Instant::now();
            if upd_tx
                .send(BgUpdate::Snapshot(Box::new(BgSnapshot {
                    queue,
                    dag,
                    flywheel,
                    blocked,
                    extras,
                    lease_dirty,
                })))
                .is_err()
            {
                break;
            }
        }
    }
}

fn canon(p: &std::path::Path) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

fn count_dirty(path: &std::path::Path) -> usize {
    // `--no-optional-locks` ensures TUI status scans never contend with
    // concurrent agents on `.git/index.lock`.
    GitRepo::run_git(path, &["--no-optional-locks", "status", "--porcelain"])
        .map(|o| o.lines().filter(|l| !l.trim().is_empty()).count())
        .unwrap_or(0)
}

/// Parallel version of `load_extra_worktrees`: scans `git status --porcelain`
/// across parked/unmanaged worktrees concurrently inside the background thread.
pub(super) fn load_extra_worktrees_parallel(repo: &GitRepo, dag: &DagReport) -> Vec<ExtraWorktree> {
    let Ok(list) = repo.list_worktrees() else {
        return Vec::new();
    };
    let mut occupied = std::collections::HashSet::new();
    for n in dag.nodes.iter().filter(|n| n.state != LeaseState::Reaped) {
        occupied.insert(canon(std::path::Path::new(&n.path)));
        if let Some(a) = n.alias_path.as_deref() {
            occupied.insert(canon(std::path::Path::new(a)));
        }
    }
    let candidates: Vec<_> = list
        .into_iter()
        .skip(1)
        .filter(|info| {
            !info.prunable
                && !info.path.components().any(|c| c.as_os_str() == ".git")
                && !occupied.contains(&canon(&info.path))
        })
        .collect();

    let mut out: Vec<ExtraWorktree> = thread::scope(|s| {
        let handles: Vec<_> = candidates
            .into_iter()
            .map(|info| {
                s.spawn(move || {
                    let name = info
                        .path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("?")
                        .to_string();
                    let kind = if name.starts_with("wt-slot-") {
                        ExtraKind::Parked
                    } else {
                        ExtraKind::Unmanaged
                    };
                    let dirty = count_dirty(&info.path);
                    ExtraWorktree {
                        name,
                        path: info.path.to_string_lossy().into_owned(),
                        branch: info.branch,
                        head: info.head,
                        kind,
                        dirty,
                    }
                })
            })
            .collect();
        handles.into_iter().filter_map(|h| h.join().ok()).collect()
    });
    out.sort_by(|a, b| {
        (a.kind == ExtraKind::Parked, &a.name).cmp(&(b.kind == ExtraKind::Parked, &b.name))
    });
    out
}

/// Parallel version of `load_lease_dirty`: scans uncommitted counts across all
/// live leased worktrees concurrently instead of serially.
pub(super) fn load_lease_dirty_parallel(dag: &DagReport) -> HashMap<String, usize> {
    let live: Vec<(&str, &str)> = dag
        .nodes
        .iter()
        .filter(|n| n.state != LeaseState::Reaped && !n.landed)
        .map(|n| (n.name.as_str(), n.path.as_str()))
        .collect();

    thread::scope(|s| {
        let handles: Vec<_> = live
            .into_iter()
            .map(|(name, path)| {
                s.spawn(move || {
                    let dirty = count_dirty(std::path::Path::new(path));
                    (name.to_string(), dirty)
                })
            })
            .collect();
        handles.into_iter().filter_map(|h| h.join().ok()).collect()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn run_git(dir: &std::path::Path, args: &[&str]) {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn full_wake_channel_preserves_latest_requests() {
        let (wake_tx, wake_rx) = mpsc::sync_channel(1);
        let (_upd_tx, upd_rx) = mpsc::sync_channel(1);
        let worker = BgWorker {
            pending: Arc::default(),
            wake_tx: Some(wake_tx),
            upd_rx,
            handle: None,
        };
        worker.send(BgRequest::RefreshNow);
        for rev in ["first", "last"] {
            worker.send(BgRequest::Inspect {
                rev: rev.into(),
                need_diff: true,
            });
        }
        assert!(wake_rx.try_recv().is_ok());
        assert!(wake_rx.try_recv().is_err());
        let pending = worker.pending.lock().expect("pending requests");
        assert!(pending.force_refresh);
        assert_eq!(pending.inspect, Some(("last".into(), true)));
    }

    #[test]
    fn bg_worker_delivers_snapshot_and_inspector_asynchronously() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("repo");
        fs::create_dir_all(&dir).unwrap();
        run_git(&dir, &["init", "-b", "main"]);
        run_git(&dir, &["config", "user.name", "Test"]);
        run_git(&dir, &["config", "user.email", "test@example.com"]);
        run_git(&dir, &["config", "commit.gpgsign", "false"]);
        fs::write(dir.join("hello.txt"), "hello\n").unwrap();
        run_git(&dir, &["add", "."]);
        run_git(&dir, &["commit", "-m", "feat: fast background worker"]);

        let repo = GitRepo::discover(&dir).unwrap();
        let paths = MqPaths::from_common_dir(repo.common_dir());
        let sha = repo.rev_parse("HEAD").unwrap();

        let worker = BgWorker::spawn(repo, paths, "main".into(), 4);
        worker.send(BgRequest::Inspect {
            rev: sha.clone(),
            need_diff: true,
        });

        let mut got_snap = false;
        let mut got_inspect = false;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && !(got_snap && got_inspect) {
            if let Some(upd) = worker.try_recv() {
                match upd {
                    BgUpdate::Snapshot(snap) => {
                        assert_eq!(snap.queue.target_branch, "main");
                        got_snap = true;
                    }
                    BgUpdate::Inspector { rev, commit, diff } => {
                        assert_eq!(rev, sha);
                        assert_eq!(
                            commit.and_then(|(t, _)| t).as_deref(),
                            Some("feat: fast background worker")
                        );
                        assert!(diff.unwrap_or_default().contains("hello.txt"));
                        got_inspect = true;
                    }
                    BgUpdate::Activity { .. } => {}
                }
            } else {
                thread::sleep(Duration::from_millis(10));
            }
        }
        assert!(got_snap, "expected background Snapshot update");
        assert!(got_inspect, "expected background Inspector update");
    }

    #[test]
    fn state_fingerprint_changes_on_metadata_write_and_intervals_back_off_when_idle() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("repo");
        fs::create_dir_all(&dir).unwrap();
        run_git(&dir, &["init", "-b", "main"]);
        let repo = GitRepo::discover(&dir).unwrap();
        let paths = MqPaths::from_common_dir(repo.common_dir());
        paths.ensure_dirs().unwrap();

        let fp1 = state_fingerprint(&paths, &repo);
        assert_eq!(fp1, state_fingerprint(&paths, &repo));

        fs::write(&paths.state_file, "{}\n").unwrap();
        let fp2 = state_fingerprint(&paths, &repo);
        assert_ne!(fp1, fp2);

        let (act_r, act_e) = adaptive_intervals(true);
        let (idle_r, idle_e) = adaptive_intervals(false);
        assert!(idle_r > act_r);
        assert!(idle_e > act_e);
    }
}
