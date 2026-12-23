//! Append-only SRE JSONL telemetry (per-repo and global) for usage, latency, errors, and worktrees.

use crate::core::state::{compute_latency_dist, peak_window_count, LatencyDist};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const COMPACT_BYTES_THRESHOLD: u64 = 1_048_576; // 1 MiB
const KEEP_RAW_EVENTS: usize = 2_000;
const KEEP_RAW_AGE_SECS: u64 = 30 * 24 * 3600;

fn default_legacy_verify_calls() -> usize {
    1
}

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
        #[serde(default)]
        verify_mode: String,
        #[serde(default)]
        barrier_class: String,
        #[serde(default)]
        impact_secs: f64,
        #[serde(default)]
        gate_secs: f64,
        #[serde(default)]
        coalesce_secs: f64,
        #[serde(default)]
        targets_run: usize,
        #[serde(default = "default_legacy_verify_calls")]
        verify_calls: usize,
        #[serde(default)]
        scope_quarantines: usize,
        #[serde(default)]
        gate_retries: usize,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        custom_metrics: BTreeMap<String, serde_json::Value>,
    },
    ImpactFallback {
        ts: u64,
        repo: String,
        driver: String,
        reason: String,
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
    Fix {
        ts: u64,
        repo: String,
        status: String,
    },
    Rollup {
        ts: u64,
        repo: String,
        submits: u64,
        stacked_submits: u64,
        batches: u64,
        landed: u64,
        quarantined: u64,
        conflicts: u64,
        bisects: u64,
        claims: u64,
        #[serde(default)]
        fixes_dispatched: u64,
        #[serde(default)]
        fixes_completed: u64,
        #[serde(default)]
        fixes_failed: u64,
        wt_created: u64,
        wt_stacked: u64,
        wt_pruned: u64,
        wt_archived: u64,
        wt_reaped: u64,
        #[serde(default)]
        scoped_batches: u64,
        #[serde(default)]
        full_batches: u64,
        #[serde(default)]
        barrier_structural: u64,
        #[serde(default)]
        barrier_mq_tag: u64,
        #[serde(default)]
        barrier_module_ref: u64,
        #[serde(default)]
        barrier_untracked: u64,
        #[serde(default)]
        barrier_error_or_timeout: u64,
        #[serde(default)]
        total_verify_calls: u64,
        #[serde(default)]
        scope_quarantines: u64,
        #[serde(default)]
        gate_retries: u64,
        #[serde(default)]
        coalesce_waits: u64,
        #[serde(default)]
        coalesce_hits: u64,
        #[serde(default)]
        scoped_targets_sum: u64,
        #[serde(default)]
        bazel_delta_snapshot_hits: u64,
        #[serde(default)]
        bazel_delta_snapshot_misses: u64,
        #[serde(default)]
        impact_fallbacks: u64,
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
    #[serde(default)]
    pub fixes_dispatched: u64,
    #[serde(default)]
    pub fixes_completed: u64,
    #[serde(default)]
    pub fixes_failed: u64,
    pub wt_created: u64,
    pub wt_stacked: u64,
    pub wt_pruned: u64,
    pub wt_archived: u64,
    pub wt_reaped: u64,
    #[serde(default)]
    pub scoped_batches: u64,
    #[serde(default)]
    pub full_batches: u64,
    #[serde(default)]
    pub barrier_structural: u64,
    #[serde(default)]
    pub barrier_mq_tag: u64,
    #[serde(default)]
    pub barrier_module_ref: u64,
    #[serde(default)]
    pub barrier_untracked: u64,
    #[serde(default)]
    pub barrier_error_or_timeout: u64,
    #[serde(default)]
    pub total_verify_calls: u64,
    #[serde(default)]
    pub scope_quarantines: u64,
    #[serde(default)]
    pub gate_retries: u64,
    #[serde(default)]
    pub coalesce_waits: u64,
    #[serde(default)]
    pub coalesce_hits: u64,
    #[serde(default)]
    pub scoped_targets_sum: u64,
    #[serde(default)]
    pub bazel_delta_snapshot_hits: u64,
    #[serde(default)]
    pub bazel_delta_snapshot_misses: u64,
    #[serde(default)]
    pub impact_fallbacks: u64,
    #[serde(default)]
    pub avg_scoped_targets: f64,
    pub peak_1h_landed: u64,
    pub verify_latency: LatencyDist,
    #[serde(default)]
    pub impact_latency: LatencyDist,
    #[serde(default)]
    pub gate_latency: LatencyDist,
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
    let mut impact_samples = Vec::new();
    let mut gate_samples = Vec::new();
    let mut landed_ts = Vec::new();

    for line in BufReader::new(file).lines().map_while(Result::ok) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(ev) = serde_json::from_str::<MetricsEvent>(trimmed) else {
            continue;
        };
        repos.insert(event_repo(&ev).to_string());
        if let MetricsEvent::Batch {
            ts,
            landed,
            verify_secs,
            impact_secs,
            gate_secs,
            ..
        } = &ev
        {
            verify_samples.push(*verify_secs);
            if *impact_secs > 0.0 {
                impact_samples.push(*impact_secs);
            }
            if *gate_secs > 0.0 {
                gate_samples.push(*gate_secs);
            }
            for _ in 0..*landed {
                landed_ts.push(*ts);
            }
        }
        apply_event_counts(&mut rollup, &ev);
    }

    rollup.repos_count = repos.len() as u64;
    rollup.verify_latency = compute_latency_dist(&mut verify_samples);
    rollup.impact_latency = compute_latency_dist(&mut impact_samples);
    rollup.gate_latency = compute_latency_dist(&mut gate_samples);
    rollup.avg_scoped_targets = if rollup.scoped_batches > 0 {
        rollup.scoped_targets_sum as f64 / rollup.scoped_batches as f64
    } else {
        0.0
    };
    rollup.peak_1h_landed = peak_window_count(&mut landed_ts, 3600);
    rollup
}

fn append_line(path: &Path, line: &str) {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(file, "{line}");
        if file.metadata().is_ok_and(|m| m.len() > COMPACT_BYTES_THRESHOLD) {
            compact_with_limits(path, KEEP_RAW_EVENTS, KEEP_RAW_AGE_SECS, now_unix());
        }
    }
}

pub fn compact_with_limits(path: &Path, keep_recent: usize, max_age_secs: u64, now: u64) {
    struct UnlockOnDrop(fs::File);
    impl Drop for UnlockOnDrop {
        fn drop(&mut self) {
            let _ = self.0.unlock();
        }
    }

    let lock_path = path.with_extension("jsonl.lock");
    let Ok(lock_file) = OpenOptions::new().create(true).write(true).truncate(false).open(&lock_path) else {
        return;
    };
    if lock_file.try_lock_exclusive().is_err() {
        return;
    }
    let _lock_guard = UnlockOnDrop(lock_file);

    let Ok(file) = fs::File::open(path) else {
        return;
    };
    let events: Vec<MetricsEvent> = BufReader::new(file)
        .lines()
        .map_while(Result::ok)
        .filter_map(|l| serde_json::from_str::<MetricsEvent>(l.trim()).ok())
        .collect();

    if events.len() <= keep_recent {
        return;
    }

    let cutoff = now.saturating_sub(max_age_secs);
    let min_keep_idx = events.len().saturating_sub(keep_recent);
    let mut rollups: BTreeMap<String, MetricsRollup> = BTreeMap::new();
    let mut kept = Vec::with_capacity(keep_recent);

    for (idx, ev) in events.into_iter().enumerate() {
        let is_rollup = matches!(ev, MetricsEvent::Rollup { .. });
        let ts = event_ts(&ev);
        if !is_rollup && idx >= min_keep_idx && ts >= cutoff {
            kept.push(ev);
        } else {
            let entry = rollups.entry(event_repo(&ev).to_string()).or_default();
            apply_event_counts(entry, &ev);
        }
    }

    let tmp_path = path.with_extension(format!("jsonl.tmp.{}", std::process::id()));
    let Ok(mut out) = OpenOptions::new().create(true).write(true).truncate(true).open(&tmp_path) else {
        return;
    };
    for (repo, r) in rollups {
        let ev = MetricsEvent::Rollup {
            ts: now,
            repo,
            submits: r.submits,
            stacked_submits: r.stacked_submits,
            batches: r.batches,
            landed: r.landed,
            quarantined: r.quarantined,
            conflicts: r.conflicts,
            bisects: r.bisects,
            claims: r.claims,
            fixes_dispatched: r.fixes_dispatched,
            fixes_completed: r.fixes_completed,
            fixes_failed: r.fixes_failed,
            wt_created: r.wt_created,
            wt_stacked: r.wt_stacked,
            wt_pruned: r.wt_pruned,
            wt_archived: r.wt_archived,
            wt_reaped: r.wt_reaped,
            scoped_batches: r.scoped_batches,
            full_batches: r.full_batches,
            barrier_structural: r.barrier_structural,
            barrier_mq_tag: r.barrier_mq_tag,
            barrier_module_ref: r.barrier_module_ref,
            barrier_untracked: r.barrier_untracked,
            barrier_error_or_timeout: r.barrier_error_or_timeout,
            total_verify_calls: r.total_verify_calls,
            scope_quarantines: r.scope_quarantines,
            gate_retries: r.gate_retries,
            coalesce_waits: r.coalesce_waits,
            coalesce_hits: r.coalesce_hits,
            scoped_targets_sum: r.scoped_targets_sum,
            bazel_delta_snapshot_hits: r.bazel_delta_snapshot_hits,
            bazel_delta_snapshot_misses: r.bazel_delta_snapshot_misses,
            impact_fallbacks: r.impact_fallbacks,
        };
        if let Ok(line) = serde_json::to_string(&ev) {
            let _ = writeln!(out, "{line}");
        }
    }
    for ev in kept {
        if let Ok(line) = serde_json::to_string(&ev) {
            let _ = writeln!(out, "{line}");
        }
    }
    let _ = out.sync_all();
    let _ = fs::rename(&tmp_path, path);
}

fn event_ts(ev: &MetricsEvent) -> u64 {
    match ev {
        MetricsEvent::Submit { ts, .. }
        | MetricsEvent::Batch { ts, .. }
        | MetricsEvent::ImpactFallback { ts, .. }
        | MetricsEvent::Claim { ts, .. }
        | MetricsEvent::Worktree { ts, .. }
        | MetricsEvent::Fix { ts, .. }
        | MetricsEvent::Rollup { ts, .. } => *ts,
    }
}

fn event_repo(ev: &MetricsEvent) -> &str {
    match ev {
        MetricsEvent::Submit { repo, .. }
        | MetricsEvent::Batch { repo, .. }
        | MetricsEvent::ImpactFallback { repo, .. }
        | MetricsEvent::Claim { repo, .. }
        | MetricsEvent::Worktree { repo, .. }
        | MetricsEvent::Fix { repo, .. }
        | MetricsEvent::Rollup { repo, .. } => repo,
    }
}

fn apply_event_counts(r: &mut MetricsRollup, ev: &MetricsEvent) {
    match ev {
        MetricsEvent::Submit { stacked, .. } => {
            r.submits += 1;
            if *stacked {
                r.stacked_submits += 1;
            }
        }
        MetricsEvent::Batch {
            batch_size,
            landed,
            quarantined,
            conflicts,
            bisects,
            verify_mode,
            barrier_class,
            coalesce_secs,
            targets_run,
            verify_calls,
            scope_quarantines,
            gate_retries,
            custom_metrics,
            ..
        } => {
            r.batches += 1;
            r.landed += *landed as u64;
            r.quarantined += *quarantined as u64;
            r.conflicts += *conflicts as u64;
            r.bisects += *bisects as u64;
            if verify_mode == "scoped" {
                r.scoped_batches += 1;
                r.scoped_targets_sum += *targets_run as u64;
            } else if verify_mode == "full" {
                r.full_batches += 1;
            }
            match barrier_class.as_str() {
                "structural" => r.barrier_structural += 1,
                "mq_barrier_tag" => r.barrier_mq_tag += 1,
                "module_ref" => r.barrier_module_ref += 1,
                "untracked" => r.barrier_untracked += 1,
                "error_or_timeout" => r.barrier_error_or_timeout += 1,
                _ => {}
            }
            // P0.2 invariant: preserve explicit `verify_calls == 0` verbatim (never convert 0 -> 1).
            r.total_verify_calls += *verify_calls as u64;
            r.scope_quarantines += *scope_quarantines as u64;
            r.gate_retries += *gate_retries as u64;
            if *coalesce_secs > 0.0 {
                r.coalesce_waits += 1;
                if *batch_size > 1 {
                    r.coalesce_hits += 1;
                }
            }
            if let Some(hit) = custom_metrics
                .get("bazel_delta_base_snapshot_hit")
                .and_then(|v| v.as_bool())
            {
                if hit {
                    r.bazel_delta_snapshot_hits += 1;
                } else {
                    r.bazel_delta_snapshot_misses += 1;
                }
            }
        }
        MetricsEvent::ImpactFallback { .. } => {
            r.impact_fallbacks += 1;
        }
        MetricsEvent::Claim { .. } => {
            r.claims += 1;
        }
        MetricsEvent::Worktree { action, .. } => match action.as_str() {
            "new" => r.wt_created += 1,
            "stacked_new" => {
                r.wt_created += 1;
                r.wt_stacked += 1;
            }
            "prune" => r.wt_pruned += 1,
            "archive" => r.wt_archived += 1,
            "reap_expired" => r.wt_reaped += 1,
            _ => {}
        },
        MetricsEvent::Fix { status, .. } => match status.as_str() {
            "spawned" => r.fixes_dispatched += 1,
            "completed" => {
                r.fixes_dispatched += 1;
                r.fixes_completed += 1;
            }
            "detached_completed" => {
                r.fixes_completed += 1;
            }
            "failed" | "max_attempts_reached" => {
                r.fixes_dispatched += 1;
                r.fixes_failed += 1;
            }
            "detached_failed" => {
                r.fixes_failed += 1;
            }
            _ => {}
        },
        MetricsEvent::Rollup {
            submits,
            stacked_submits,
            batches,
            landed,
            quarantined,
            conflicts,
            bisects,
            claims,
            fixes_dispatched,
            fixes_completed,
            fixes_failed,
            wt_created,
            wt_stacked,
            wt_pruned,
            wt_archived,
            wt_reaped,
            scoped_batches,
            full_batches,
            barrier_structural,
            barrier_mq_tag,
            barrier_module_ref,
            barrier_untracked,
            barrier_error_or_timeout,
            total_verify_calls,
            scope_quarantines,
            gate_retries,
            coalesce_waits,
            coalesce_hits,
            scoped_targets_sum,
            bazel_delta_snapshot_hits,
            bazel_delta_snapshot_misses,
            impact_fallbacks,
            ..
        } => {
            r.submits += submits;
            r.stacked_submits += stacked_submits;
            r.batches += batches;
            r.landed += landed;
            r.quarantined += quarantined;
            r.conflicts += conflicts;
            r.bisects += bisects;
            r.claims += claims;
            r.fixes_dispatched += fixes_dispatched;
            r.fixes_completed += fixes_completed;
            r.fixes_failed += fixes_failed;
            r.wt_created += wt_created;
            r.wt_stacked += wt_stacked;
            r.wt_pruned += wt_pruned;
            r.wt_archived += wt_archived;
            r.wt_reaped += wt_reaped;
            r.scoped_batches += scoped_batches;
            r.full_batches += full_batches;
            r.barrier_structural += barrier_structural;
            r.barrier_mq_tag += barrier_mq_tag;
            r.barrier_module_ref += barrier_module_ref;
            r.barrier_untracked += barrier_untracked;
            r.barrier_error_or_timeout += barrier_error_or_timeout;
            r.total_verify_calls += total_verify_calls;
            r.scope_quarantines += scope_quarantines;
            r.gate_retries += gate_retries;
            r.coalesce_waits += coalesce_waits;
            r.coalesce_hits += coalesce_hits;
            r.scoped_targets_sum += scoped_targets_sum;
            r.bazel_delta_snapshot_hits += bazel_delta_snapshot_hits;
            r.bazel_delta_snapshot_misses += bazel_delta_snapshot_misses;
            r.impact_fallbacks += impact_fallbacks;
        }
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
                verify_mode: "scoped".into(),
                barrier_class: "none".into(),
                impact_secs: 1.5,
                gate_secs: 2.0,
                coalesce_secs: 10.0,
                targets_run: 3,
                verify_calls: 1,
                scope_quarantines: 0,
                gate_retries: 1,
                custom_metrics: Default::default(),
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
                verify_mode: "full".into(),
                barrier_class: "structural".into(),
                impact_secs: 2.5,
                gate_secs: 6.5,
                coalesce_secs: 0.0,
                targets_run: 0,
                verify_calls: 2,
                scope_quarantines: 1,
                gate_retries: 0,
                custom_metrics: Default::default(),
            },
            MetricsEvent::Claim { ts: 130, repo: "beta".into() },
            MetricsEvent::Fix { ts: 135, repo: "beta".into(), status: "completed".into() },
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
        assert_eq!(r.fixes_dispatched, 1);
        assert_eq!(r.fixes_completed, 1);
        assert_eq!(r.fixes_failed, 0);
        assert_eq!(r.wt_created, 1);
        assert_eq!(r.wt_stacked, 1);
        assert_eq!(r.wt_pruned, 1);
        assert_eq!(r.peak_1h_landed, 4);
        assert_eq!(r.verify_latency.count, 2);
        assert_eq!(r.verify_latency.min_secs, 3.5);
        assert_eq!(r.verify_latency.max_secs, 9.0);
        assert_eq!(r.scoped_batches, 1);
        assert_eq!(r.full_batches, 1);
        assert_eq!(r.barrier_structural, 1);
        assert_eq!(r.total_verify_calls, 3);
        assert_eq!(r.scope_quarantines, 1);
        assert_eq!(r.gate_retries, 1);
        assert_eq!(r.coalesce_waits, 1);
        assert_eq!(r.coalesce_hits, 1);
        assert_eq!(r.avg_scoped_targets, 3.0);
        assert_eq!(r.impact_latency.p50_secs, 2.0);
        assert_eq!(r.gate_latency.count, 2);
    }

    #[test]
    fn legacy_batch_lines_and_sre_fields_survive_compaction() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("metrics.jsonl");
        let legacy = r#"{"kind":"batch","ts":10,"repo":"alpha","batch_number":1,"batch_size":1,"landed":1,"quarantined":0,"conflicts":0,"bisects":0,"verify_secs":4.0}"#;
        append_line(&path, legacy);
        let ev = MetricsEvent::Batch {
            ts: 20,
            repo: "alpha".into(),
            batch_number: 2,
            batch_size: 2,
            landed: 1,
            quarantined: 1,
            conflicts: 0,
            bisects: 1,
            verify_secs: 8.0,
            verify_mode: "scoped".into(),
            barrier_class: "none".into(),
            impact_secs: 1.0,
            gate_secs: 7.0,
            coalesce_secs: 10.0,
            targets_run: 5,
            verify_calls: 2,
            scope_quarantines: 1,
            gate_retries: 2,
            custom_metrics: Default::default(),
        };
        append_line(&path, &serde_json::to_string(&ev).unwrap());
        let ev2 = MetricsEvent::Batch {
            ts: 1000,
            repo: "alpha".into(),
            batch_number: 3,
            batch_size: 1,
            landed: 1,
            quarantined: 0,
            conflicts: 0,
            bisects: 0,
            verify_secs: 2.0,
            verify_mode: "full".into(),
            barrier_class: "error_or_timeout".into(),
            impact_secs: 0.5,
            gate_secs: 1.5,
            coalesce_secs: 5.0,
            targets_run: 0,
            verify_calls: 1,
            scope_quarantines: 0,
            gate_retries: 0,
            custom_metrics: Default::default(),
        };
        append_line(&path, &serde_json::to_string(&ev2).unwrap());

        compact_with_limits(&path, 1, 500, 1000);
        let r = summarize_log(&path);
        assert_eq!(r.batches, 3);
        assert_eq!(r.scoped_batches, 1);
        assert_eq!(r.full_batches, 1);
        assert_eq!(r.barrier_error_or_timeout, 1);
        assert_eq!(r.total_verify_calls, 4);
        assert_eq!(r.scope_quarantines, 1);
        assert_eq!(r.gate_retries, 2);
        assert_eq!(r.coalesce_waits, 2);
        assert_eq!(r.coalesce_hits, 1);
        assert_eq!(r.avg_scoped_targets, 5.0);
    }

    #[test]
    fn compact_preserves_lifetime_totals_and_merges_existing_rollups() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("metrics.jsonl");
        let events = [
            MetricsEvent::Submit { ts: 10, repo: "alpha".into(), stacked: true },
            MetricsEvent::Batch {
                ts: 20,
                repo: "alpha".into(),
                batch_number: 1,
                batch_size: 2,
                landed: 2,
                quarantined: 0,
                conflicts: 0,
                bisects: 0,
                verify_secs: 4.0,
                verify_mode: String::new(),
                barrier_class: String::new(),
                impact_secs: 0.0,
                gate_secs: 0.0,
                coalesce_secs: 0.0,
                targets_run: 0,
                verify_calls: 1,
                scope_quarantines: 0,
                gate_retries: 0,
                custom_metrics: Default::default(),
            },
            MetricsEvent::Claim { ts: 30, repo: "alpha".into() },
            MetricsEvent::Batch {
                ts: 1000,
                repo: "alpha".into(),
                batch_number: 2,
                batch_size: 1,
                landed: 1,
                quarantined: 0,
                conflicts: 0,
                bisects: 0,
                verify_secs: 2.0,
                verify_mode: String::new(),
                barrier_class: String::new(),
                impact_secs: 0.0,
                gate_secs: 0.0,
                coalesce_secs: 0.0,
                targets_run: 0,
                verify_calls: 1,
                scope_quarantines: 0,
                gate_retries: 0,
                custom_metrics: Default::default(),
            },
        ];
        for ev in &events {
            append_line(&path, &serde_json::to_string(ev).unwrap());
        }

        // Keep only the most recent 1 event; fold the first 3 into a Rollup.
        compact_with_limits(&path, 1, 500, 1000);
        let first = summarize_log(&path);
        assert_eq!(first.submits, 1);
        assert_eq!(first.stacked_submits, 1);
        assert_eq!(first.batches, 2);
        assert_eq!(first.landed, 3);
        assert_eq!(first.claims, 1);
        assert_eq!(first.verify_latency.count, 1);
        assert_eq!(first.verify_latency.p50_secs, 2.0);

        // Append one more event and re-compact; existing Rollup must fold cleanly without double-counting.
        append_line(
            &path,
            &serde_json::to_string(&MetricsEvent::Batch {
                ts: 1100,
                repo: "alpha".into(),
                batch_number: 3,
                batch_size: 1,
                landed: 1,
                quarantined: 0,
                conflicts: 0,
                bisects: 0,
                verify_secs: 6.0,
                verify_mode: String::new(),
                barrier_class: String::new(),
                impact_secs: 0.0,
                gate_secs: 0.0,
                coalesce_secs: 0.0,
                targets_run: 0,
                verify_calls: 1,
                scope_quarantines: 0,
                gate_retries: 0,
                custom_metrics: Default::default(),
            })
            .unwrap(),
        );
        compact_with_limits(&path, 1, 500, 1100);
        let second = summarize_log(&path);
        assert_eq!(second.submits, 1);
        assert_eq!(second.batches, 3);
        assert_eq!(second.landed, 4);
        assert_eq!(second.claims, 1);
        assert_eq!(second.verify_latency.count, 1);
        assert_eq!(second.verify_latency.p50_secs, 6.0);
    }

    #[test]
    fn explicit_zero_verify_calls_is_preserved_without_converting_to_one() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("metrics.jsonl");
        let zero_ev = MetricsEvent::Batch {
            ts: 500,
            repo: "alpha".into(),
            batch_number: 1,
            batch_size: 1,
            landed: 0,
            quarantined: 0,
            conflicts: 0,
            bisects: 0,
            verify_secs: 0.01,
            verify_mode: "scoped".into(),
            barrier_class: "none".into(),
            impact_secs: 0.0,
            gate_secs: 0.0,
            coalesce_secs: 0.0,
            targets_run: 0,
            verify_calls: 0,
            scope_quarantines: 0,
            gate_retries: 0,
            custom_metrics: Default::default(),
        };
        append_line(&path, &serde_json::to_string(&zero_ev).unwrap());
        let r1 = summarize_log(&path);
        assert_eq!(
            r1.total_verify_calls, 0,
            "explicit verify_calls=0 must NEVER be inflated to 1"
        );

        // Also verify compaction into Rollup preserves verify_calls=0.
        append_line(
            &path,
            &serde_json::to_string(&MetricsEvent::Claim {
                ts: 1000,
                repo: "alpha".into(),
            })
            .unwrap(),
        );
        compact_with_limits(&path, 1, 100, 1000);
        let r2 = summarize_log(&path);
        assert_eq!(r2.total_verify_calls, 0);
        assert_eq!(r2.claims, 1);
    }
}
