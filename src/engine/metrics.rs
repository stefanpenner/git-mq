//! Append-only SRE JSONL telemetry (per-repo and global) for usage, latency, errors, and worktrees.

use crate::core::state::{compute_latency_dist, peak_window_count, LatencyDist};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MetricsEvent {
    Submit {
        ts: u64,
        repo: String,
        stacked: bool,
    },
    Batch {
        ts: u64,
        repo: String,
        batch_number: u64,
        batch_size: usize,
        landed: usize,
        quarantined: usize,
        conflicts: usize,
        bisects: usize,
        verify_secs: f64,
    },
    Claim {
        ts: u64,
        repo: String,
    },
    Worktree {
        ts: u64,
        repo: String,
        action: String,
    },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct MetricsRollup {
    pub repos_count: u64,
    pub submits: u64,
    pub stacked_submits: u64,
    pub batches: u64,
    pub landed: u64,
    pub quarantined: u64,
    pub conflicts: u64,
    pub bisects: u64,
    pub claims: u64,
    pub wt_created: u64,
    pub wt_stacked: u64,
    pub wt_pruned: u64,
    pub wt_archived: u64,
    pub wt_reaped: u64,
    pub peak_1h_landed: u64,
    pub verify_latency: LatencyDist,
}

pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub fn repo_metrics_path(mq_root: &Path) -> PathBuf {
    mq_root.join("metrics.jsonl")
}

pub fn global_metrics_path() -> Option<PathBuf> {
    if std::env::var_os("GIT_MQ_NO_METRICS").is_some_and(|v| v == "1") {
        return None;
    }
    if let Some(xdg) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(xdg).join("git-mq").join("metrics.jsonl"));
    }
    let home = std::env::var_os("HOME").filter(|v| !v.is_empty())?;
    Some(
        PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("git-mq")
            .join("metrics.jsonl"),
    )
}

pub fn record(repo_path: &Path, event: &MetricsEvent) {
    let Ok(line) = serde_json::to_string(event) else {
        return;
    };
    append_line(repo_path, &line);
    if let Some(global) = global_metrics_path() {
        append_line(&global, &line);
    }
}

pub fn summarize_log(path: &Path) -> MetricsRollup {
    let Ok(file) = fs::File::open(path) else {
        return MetricsRollup::default();
    };
    let mut rollup = MetricsRollup::default();
    let mut repos = BTreeSet::new();
    let mut verify_samples = Vec::new();
    let mut landed_ts = Vec::new();

    for line in BufReader::new(file).lines().map_while(Result::ok) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(ev) = serde_json::from_str::<MetricsEvent>(trimmed) else {
            continue;
        };
        match ev {
            MetricsEvent::Submit { repo, stacked, .. } => {
                repos.insert(repo);
                rollup.submits += 1;
                if stacked {
                    rollup.stacked_submits += 1;
                }
            }
            MetricsEvent::Batch {
                ts,
                repo,
                landed,
                quarantined,
                conflicts,
                bisects,
                verify_secs,
                ..
            } => {
                repos.insert(repo);
                rollup.batches += 1;
                rollup.landed += landed as u64;
                rollup.quarantined += quarantined as u64;
                rollup.conflicts += conflicts as u64;
                rollup.bisects += bisects as u64;
                verify_samples.push(verify_secs);
                for _ in 0..landed {
                    landed_ts.push(ts);
                }
            }
            MetricsEvent::Claim { repo, .. } => {
                repos.insert(repo);
                rollup.claims += 1;
            }
            MetricsEvent::Worktree { repo, action, .. } => {
                repos.insert(repo);
                match action.as_str() {
                    "new" => rollup.wt_created += 1,
                    "stacked_new" => {
                        rollup.wt_created += 1;
                        rollup.wt_stacked += 1;
                    }
                    "prune" => rollup.wt_pruned += 1,
                    "archive" => rollup.wt_archived += 1,
                    "reap_expired" => rollup.wt_reaped += 1,
                    _ => {}
                }
            }
        }
    }

    rollup.repos_count = repos.len() as u64;
    rollup.verify_latency = compute_latency_dist(&mut verify_samples);
    rollup.peak_1h_landed = peak_window_count(&mut landed_ts, 3600);
    rollup
}

fn append_line(path: &Path, line: &str) {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(file, "{line}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn summarize_empty_and_malformed_lines_is_resilient() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("metrics.jsonl");
        assert_eq!(summarize_log(&path).batches, 0);

        fs::write(&path, "not json\n\n").unwrap();
        assert_eq!(summarize_log(&path).batches, 0);
    }

    #[test]
    fn record_and_summarize_aggregates_all_event_kinds() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("metrics.jsonl");
        let events = [
            MetricsEvent::Submit { ts: 100, repo: "alpha".into(), stacked: false },
            MetricsEvent::Submit { ts: 101, repo: "alpha".into(), stacked: true },
            MetricsEvent::Batch {
                ts: 110,
                repo: "alpha".into(),
                batch_number: 1,
                batch_size: 2,
                landed: 2,
                quarantined: 0,
                conflicts: 0,
                bisects: 0,
                verify_secs: 3.5,
            },
            MetricsEvent::Batch {
                ts: 120,
                repo: "beta".into(),
                batch_number: 1,
                batch_size: 3,
                landed: 2,
                quarantined: 1,
                conflicts: 1,
                bisects: 1,
                verify_secs: 9.0,
            },
            MetricsEvent::Claim { ts: 130, repo: "beta".into() },
            MetricsEvent::Worktree { ts: 140, repo: "alpha".into(), action: "stacked_new".into() },
            MetricsEvent::Worktree { ts: 150, repo: "alpha".into(), action: "prune".into() },
        ];
        for ev in &events {
            let line = serde_json::to_string(ev).unwrap();
            append_line(&path, &line);
        }

        let r = summarize_log(&path);
        assert_eq!(r.repos_count, 2);
        assert_eq!(r.submits, 2);
        assert_eq!(r.stacked_submits, 1);
        assert_eq!(r.batches, 2);
        assert_eq!(r.landed, 4);
        assert_eq!(r.quarantined, 1);
        assert_eq!(r.conflicts, 1);
        assert_eq!(r.bisects, 1);
        assert_eq!(r.claims, 1);
        assert_eq!(r.wt_created, 1);
        assert_eq!(r.wt_stacked, 1);
        assert_eq!(r.wt_pruned, 1);
        assert_eq!(r.peak_1h_landed, 4);
        assert_eq!(r.verify_latency.count, 2);
        assert_eq!(r.verify_latency.min_secs, 3.5);
        assert_eq!(r.verify_latency.max_secs, 9.0);
    }
}
