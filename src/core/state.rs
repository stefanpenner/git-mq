use serde::{Deserialize, Serialize};
use std::fmt;

/// Priority level for queue scheduling. Higher priority items drain first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Priority {
    Low = 0,
    #[default]
    Normal = 1,
    High = 2,
    Urgent = 3,
}

impl Priority {
    pub fn parse_str(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "low" => Some(Self::Low),
            "normal" => Some(Self::Normal),
            "high" => Some(Self::High),
            "urgent" => Some(Self::Urgent),
            _ => None,
        }
    }

    pub fn bump(self) -> Self {
        match self {
            Self::Low => Self::Normal,
            Self::Normal => Self::High,
            Self::High => Self::Urgent,
            Self::Urgent => Self::Low,
        }
    }
}

impl fmt::Display for Priority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::Low => "low",
            Self::Normal => "normal",
            Self::High => "high",
            Self::Urgent => "urgent",
        };
        f.write_str(s)
    }
}

/// Reason why a queue item entered the `Quarantined` terminal state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuarantineReason {
    GateFailed,
    RebaseConflict,
    DepFailed,
    DepCycle,
    Timeout,
    Cancelled,
    Abandoned,
    Unknown,
}

impl fmt::Display for QuarantineReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::GateFailed => "gate_failed",
            Self::RebaseConflict => "rebase_conflict",
            Self::DepFailed => "dep_failed",
            Self::DepCycle => "dep_cycle",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::Abandoned => "abandoned",
            Self::Unknown => "unknown",
        };
        f.write_str(s)
    }
}

/// Irreducible 4-state model for every submitted queue item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", content = "reason", rename_all = "snake_case")]
pub enum ItemState {
    Queued,
    Testing,
    Landed,
    Quarantined(QuarantineReason),
}

impl ItemState {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Landed | Self::Quarantined(_))
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Testing => "testing",
            Self::Landed => "landed",
            Self::Quarantined(_) => "quarantined",
        }
    }
}

/// Immutable submission record paired with its current lifecycle state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueueItem {
    pub id: String,
    pub slug: String,
    pub sha: String,
    pub branch: String,
    pub ref_name: String,
    pub priority: Priority,
    #[serde(default)]
    pub after: Vec<String>,
    pub submitted_at: u64,
    pub state: ItemState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_secs: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repro_cmd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// Live gate execution snapshot for the active batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateProgress {
    pub name: String,
    pub status: String,
    pub elapsed_secs: u64,
}

/// Node in the live bisect tree rendered by the TUI (`[b]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BisectNode {
    pub items: Vec<String>,
    pub outcome: String,
    #[serde(default)]
    pub children: Vec<BisectNode>,
}

/// Active batch currently under verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveBatch {
    pub batch_number: u64,
    pub items: Vec<String>,
    pub base_sha: String,
    pub started_at: u64,
    #[serde(default)]
    pub gates: Vec<GateProgress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_gate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bisect_tree: Option<BisectNode>,
}

/// Structured audit event appended to `events.jsonl`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventRecord {
    pub ts: u64,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_number: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_secs: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Latency distribution summary (in seconds) for SRE Golden Signals.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct LatencyDist {
    pub count: u64,
    pub min_secs: f64,
    pub p50_secs: f64,
    pub p95_secs: f64,
    pub p99_secs: f64,
    pub max_secs: f64,
    pub avg_secs: f64,
}

/// Aggregated queue metrics exposed by `git mq stats` and the TUI header.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct StatsSummary {
    pub total_submitted: u64,
    pub landed: u64,
    pub quarantined: u64,
    pub conflict_count: u64,
    pub avg_queue_wait_secs: f64,
    pub avg_verify_secs: f64,
    pub failure_rate: f64,
    pub conflict_rate: f64,
    pub landed_per_hr: f64,
    #[serde(default)]
    pub gate_failure_count: u64,
    #[serde(default)]
    pub gate_failure_rate: f64,
    #[serde(default)]
    pub batches_total: u64,
    #[serde(default)]
    pub avg_batch_size: f64,
    #[serde(default)]
    pub peak_1h_landed: u64,
    #[serde(default)]
    pub active_landed_per_hr: f64,
    #[serde(default)]
    pub queue_depth: u64,
    #[serde(default)]
    pub queued: u64,
    #[serde(default)]
    pub testing: u64,
    #[serde(default)]
    pub effective_batch_size: usize,
    #[serde(default)]
    pub consecutive_failures: u32,
    #[serde(default)]
    pub verify_latency: LatencyDist,
    #[serde(default)]
    pub wait_latency: LatencyDist,
}

/// Persisted snapshot written atomically to `<git-common-dir>/mq/state.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct QueueState {
    pub repo_name: String,
    pub target_branch: String,
    pub target_sha: String,
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_pid: Option<u32>,
    pub batch_counter: u64,
    pub consecutive_failures: u32,
    pub effective_batch_size: usize,
    pub updated_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_batch: Option<ActiveBatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_bisect_tree: Option<BisectNode>,
    #[serde(default)]
    pub items: Vec<QueueItem>,
}

impl QueueState {
    pub fn compute_stats(&self) -> StatsSummary {
        let mut landed = 0u64;
        let mut quarantined = 0u64;
        let mut conflicts = 0u64;
        let mut queued = 0u64;
        let mut testing = 0u64;
        let mut waits = Vec::new();
        let mut verifies = Vec::new();
        let mut landed_ts = Vec::new();
        let mut activity_ts = Vec::new();
        let mut min_ts = u64::MAX;
        let mut max_ts = 0u64;

        for item in &self.items {
            min_ts = min_ts.min(item.submitted_at);
            max_ts = max_ts.max(item.submitted_at);
            activity_ts.push(item.submitted_at);
            if let Some(fin) = item.finished_at {
                max_ts = max_ts.max(fin);
                activity_ts.push(fin);
                waits.push(fin.saturating_sub(item.submitted_at) as f64);
            }
            if let Some(v) = item.verify_secs {
                verifies.push(v);
            }
            match item.state {
                ItemState::Landed => {
                    landed += 1;
                    if let Some(fin) = item.finished_at {
                        landed_ts.push(fin);
                    }
                }
                ItemState::Quarantined(QuarantineReason::RebaseConflict) => {
                    quarantined += 1;
                    conflicts += 1;
                }
                ItemState::Quarantined(_) => quarantined += 1,
                ItemState::Queued => queued += 1,
                ItemState::Testing => testing += 1,
            }
        }

        let resolved = landed + quarantined;
        let gate_failure_count = quarantined.saturating_sub(conflicts);
        let failure_rate = ratio(quarantined, resolved);
        let conflict_rate = ratio(conflicts, resolved);
        let gate_failure_rate = ratio(gate_failure_count, resolved);

        let span_secs = if max_ts > min_ts {
            (max_ts - min_ts).max(60) as f64
        } else {
            3600.0
        };
        let landed_per_hr = if landed > 0 {
            landed as f64 * 3600.0 / span_secs
        } else {
            0.0
        };

        let active_secs = active_span_secs(&mut activity_ts, 1800);
        let active_landed_per_hr = if landed > 0 {
            landed as f64 * 3600.0 / active_secs.max(60.0)
        } else {
            0.0
        };

        let verify_latency = compute_latency_dist(&mut verifies);
        let wait_latency = compute_latency_dist(&mut waits);
        let peak_1h_landed = peak_window_count(&mut landed_ts, 3600);
        let avg_batch_size = if self.batch_counter > 0 {
            resolved as f64 / self.batch_counter as f64
        } else {
            0.0
        };

        StatsSummary {
            total_submitted: self.items.len() as u64,
            landed,
            quarantined,
            conflict_count: conflicts,
            avg_queue_wait_secs: wait_latency.avg_secs,
            avg_verify_secs: verify_latency.avg_secs,
            failure_rate,
            conflict_rate,
            landed_per_hr,
            gate_failure_count,
            gate_failure_rate,
            batches_total: self.batch_counter,
            avg_batch_size,
            peak_1h_landed,
            active_landed_per_hr,
            queue_depth: queued + testing,
            queued,
            testing,
            effective_batch_size: self.effective_batch_size,
            consecutive_failures: self.consecutive_failures,
            verify_latency,
            wait_latency,
        }
    }

    /// Derive explicit agent guidance ("state-guided detail") for `git mq status`.
    pub fn next_action(&self) -> String {
        if self.paused {
            return "Queue is paused. Run `git mq resume` to continue draining.".into();
        }
        if let Some(batch) = &self.active_batch {
            return format!(
                "Batch #{} is verifying ({} item(s)). Wait with `git mq watch <id>`.",
                batch.batch_number,
                batch.items.len()
            );
        }
        let queued = self
            .items
            .iter()
            .filter(|i| matches!(i.state, ItemState::Queued))
            .count();
        let failed = self
            .items
            .iter()
            .filter(|i| matches!(i.state, ItemState::Quarantined(_)))
            .count();
        if queued > 0 {
            return format!(
                "{queued} item(s) queued. Run `git mq drain --once` or start the daemon."
            );
        }
        if failed > 0 {
            return format!(
                "{failed} item(s) quarantined. Run `git mq failures --latest` to inspect."
            );
        }
        "Queue is empty and healthy. Run `git mq submit --name <slug>` to enqueue work.".into()
    }
}

fn ratio(num: u64, den: u64) -> f64 {
    if den > 0 {
        num as f64 / den as f64
    } else {
        0.0
    }
}

pub fn compute_latency_dist(samples: &mut [f64]) -> LatencyDist {
    if samples.is_empty() {
        return LatencyDist::default();
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let sum: f64 = samples.iter().sum();
    LatencyDist {
        count: samples.len() as u64,
        min_secs: samples[0],
        p50_secs: percentile_sorted(samples, 50.0),
        p95_secs: percentile_sorted(samples, 95.0),
        p99_secs: percentile_sorted(samples, 99.0),
        max_secs: samples[samples.len() - 1],
        avg_secs: sum / samples.len() as f64,
    }
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return sorted[0];
    }
    let idx = (sorted.len() - 1) as f64 * (p.clamp(0.0, 100.0) / 100.0);
    let lo = idx.floor() as usize;
    let hi = (lo + 1).min(sorted.len() - 1);
    let frac = idx - lo as f64;
    sorted[lo] + (sorted[hi] - sorted[lo]) * frac
}

pub fn peak_window_count(timestamps: &mut [u64], window_secs: u64) -> u64 {
    if timestamps.is_empty() {
        return 0;
    }
    timestamps.sort_unstable();
    let mut best = 0usize;
    let mut left = 0usize;
    for right in 0..timestamps.len() {
        while timestamps[right].saturating_sub(timestamps[left]) > window_secs {
            left += 1;
        }
        best = best.max(right - left + 1);
    }
    best as u64
}

fn active_span_secs(timestamps: &mut [u64], gap_cap_secs: u64) -> f64 {
    if timestamps.len() < 2 {
        return 0.0;
    }
    timestamps.sort_unstable();
    let mut total = 0u64;
    for pair in timestamps.windows(2) {
        total += pair[1].saturating_sub(pair[0]).min(gap_cap_secs);
    }
    total as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_dist_empty_single_and_ordered_invariants() {
        assert_eq!(compute_latency_dist(&mut []).count, 0);

        let single = compute_latency_dist(&mut [4.2]);
        assert_eq!(single.count, 1);
        assert_eq!(single.min_secs, 4.2);
        assert_eq!(single.p50_secs, 4.2);
        assert_eq!(single.p99_secs, 4.2);
        assert_eq!(single.max_secs, 4.2);

        let mut samples = [100.0, 2.0, 10.0, 20.0, 50.0];
        let dist = compute_latency_dist(&mut samples);
        assert!(dist.min_secs <= dist.p50_secs);
        assert!(dist.p50_secs <= dist.p95_secs);
        assert!(dist.p95_secs <= dist.p99_secs);
        assert!(dist.p99_secs <= dist.max_secs);
        assert_eq!(dist.p50_secs, 20.0);
    }

    #[test]
    fn peak_window_count_and_active_span_ignore_idle_gaps() {
        assert_eq!(peak_window_count(&mut [], 3600), 0);
        // 3 events in [0..100], idle gap of 10h, 2 events in [36000..36010]
        let mut ts = [36010, 10, 0, 36000, 100];
        assert_eq!(peak_window_count(&mut ts, 3600), 3);
        assert_eq!(active_span_secs(&mut ts, 1800), 1910.0);
    }
}
