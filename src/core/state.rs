use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt;

use crate::core::impact::ImpactSummary;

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

impl QuarantineReason {
    /// Final, owner-less outcomes: intentionally cancelled/replaced, or reaped after the
    /// submitter's owner window lapsed (`C` in `formal/tla/StackOwnership.tla`).
    pub fn is_cancellation(&self) -> bool {
        matches!(self, Self::Cancelled | Self::Abandoned)
    }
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

    /// True for actionable quarantine failures (excludes cancelled/replaced/reaped items).
    pub fn is_active_failure(&self) -> bool {
        matches!(self, Self::Quarantined(r) if !r.is_cancellation())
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

/// Family reported by the submitting author.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum AuthorFamily {
    Anthropic,
    Openai,
    Google,
}

impl AuthorFamily {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Anthropic => "anthropic",
            Self::Openai => "openai",
            Self::Google => "google",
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
    pub author_family: Option<AuthorFamily>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    #[serde(flatten, with = "group_keys")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_until: Option<u64>,
    /// Optional opaque external task/card ID associated with this submission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub impact: Option<ImpactSummary>,
    /// Accountable owner of a quarantined item (defaults to `submitted_by`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// Owner window end (unix secs) while quarantined; past it, waiters reap the item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_expires_at: Option<u64>,
    /// Live hand-offs so far (bounded: `MaxTransfers` in `formal/tla/ClaimLease.tla`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub owner_transfers: u32,
    /// Replacement item ID when this item was superseded via `git mq submit --replaces`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced_by: Option<String>,
    /// Optional W3C `TRACEPARENT` captured at submit time to link the caller's trace into the batch trace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traceparent: Option<String>,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// Maximum explicit ownership hand-offs per quarantined item (ClaimLease.tla `MaxTransfers`):
/// unbounded hand-offs could keep an item owned forever without anyone fixing it.
pub const MAX_OWNER_TRANSFERS: u32 = 3;

impl QueueItem {
    /// True while a quarantined item's owner window is open (`alive` in StackOwnership.tla).
    pub fn owner_alive(&self, now: u64) -> bool {
        self.owner_expires_at.is_some_and(|t| now < t)
    }

    /// Immediate replacement item ID when superseded via `--replaces`.
    /// Checks structured `replaced_by` first and falls back to legacy
    /// `"replaced by <id>"` in `failure_summary` for pre-existing `state.json` records.
    pub fn replacement_id(&self) -> Option<&str> {
        if let Some(ref next) = self.replaced_by {
            if !next.is_empty() && next != &self.id {
                return Some(next.as_str());
            }
        }
        self.failure_summary
            .as_deref()
            .and_then(|s| s.strip_prefix("replaced by "))
            .map(|s| s.split_whitespace().next().unwrap_or(""))
            .filter(|next| !next.is_empty() && *next != self.id)
    }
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
    #[serde(default)]
    pub fast_lane_overtakes: usize,
}

/// Structured audit event appended to `events.jsonl`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventRecord {
    pub ts: u64,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slug: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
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
    pub lifetime_landed: u64,
    #[serde(default)]
    pub lifetime_quarantined: u64,
    #[serde(default)]
    pub lifetime_conflicts: u64,
    #[serde(default)]
    pub lifetime_gate_failures: u64,
    /// Superseded item ID -> replacement item ID (`--replaces`), preserved across
    /// `prune_cancelled_items` so late `--after <old_id>` submissions canonicalize cleanly.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub replacements: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub items: Vec<QueueItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failure_receipts: Vec<FailureReceipt>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureReceipt {
    pub id: Option<String>,
    pub lease_id: Option<String>,
    pub group: Option<String>,
    pub origin_session: Option<String>,
    pub generation: Option<u64>,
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
            if matches!(item.state, ItemState::Quarantined(QuarantineReason::Cancelled)) {
                continue;
            }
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

        let gate_failure_count = quarantined.saturating_sub(conflicts);
        let total_landed = landed.max(self.lifetime_landed);
        let total_quarantined = quarantined.max(self.lifetime_quarantined);
        let total_conflicts = conflicts.max(self.lifetime_conflicts);
        let total_gate_failures = gate_failure_count.max(self.lifetime_gate_failures);
        let resolved = total_landed + total_quarantined;
        let failure_rate = ratio(total_quarantined, resolved);
        let conflict_rate = ratio(total_conflicts, resolved);
        let gate_failure_rate = ratio(total_gate_failures, resolved);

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
            total_submitted: (self.items.len() as u64).max(resolved + queued + testing),
            landed: total_landed,
            quarantined,
            conflict_count: total_conflicts,
            avg_queue_wait_secs: wait_latency.avg_secs,
            avg_verify_secs: verify_latency.avg_secs,
            failure_rate,
            conflict_rate,
            landed_per_hr,
            gate_failure_count: total_gate_failures,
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
            .filter(|i| i.state.is_active_failure())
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

    /// Remove intentionally cancelled/replaced items once no live watcher or active dependent references them.
    pub fn prune_cancelled_items(&mut self, mut is_watcher_alive: impl FnMut(&str) -> bool) -> usize {
        self.prune_cancelled_items_inner(&mut is_watcher_alive)
    }

    fn prune_cancelled_items_inner(
        &mut self,
        is_watcher_alive: &mut dyn FnMut(&str) -> bool,
    ) -> usize {
        for item in &self.items {
            if matches!(
                item.state,
                ItemState::Quarantined(QuarantineReason::Cancelled)
            ) {
                if let Some(next) = item.replacement_id() {
                    if let Some(current) = self.replacements.get_mut(&item.id) {
                        if current != next {
                            next.clone_into(current);
                        }
                    } else {
                        self.replacements
                            .insert(item.id.clone(), String::from(next));
                    }
                }
            }
        }
        // Rewrite active `Queued`/`Testing` dependents away from superseded IDs so replaced
        // tombstones can prune promptly without leaving stale `after` references behind.
        if !self.replacements.is_empty() {
            let mut seen = HashSet::new();
            let mut rewritten = Vec::new();
            for item in &mut self.items {
                if matches!(item.state, ItemState::Queued | ItemState::Testing)
                    && item.after.iter().any(|d| self.replacements.contains_key(d))
                {
                    for mut dep in item.after.drain(..) {
                        seen.clear();
                        let mut current = &dep;
                        while let Some((key, next)) = self.replacements.get_key_value(current) {
                            if !seen.insert(key) || next == current || next == &item.id {
                                break;
                            }
                            current = next;
                        }
                        if current != &dep {
                            dep = current.clone();
                        }
                        if dep != item.id && !rewritten.contains(&dep) {
                            rewritten.push(dep);
                        }
                    }
                    std::mem::swap(&mut item.after, &mut rewritten);
                }
            }
        }
        let live_deps: HashSet<String> = self
            .items
            .iter()
            .filter(|i| matches!(i.state, ItemState::Queued | ItemState::Testing))
            .flat_map(|i| i.after.iter().cloned())
            .collect();
        let before = self.items.len();
        self.items.retain(|i| {
            let is_cancelled =
                matches!(i.state, ItemState::Quarantined(QuarantineReason::Cancelled));
            if !is_cancelled {
                return true;
            }
            live_deps.contains(&i.id) || is_watcher_alive(&i.id)
        });
        while self.replacements.len() > 512 {
            self.replacements.pop_first();
        }
        before.saturating_sub(self.items.len())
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
    let mut left = timestamps.iter().peekable();
    let mut count = 0usize;
    for &right in timestamps.iter() {
        count += 1;
        while left
            .next_if(|&&t| right.saturating_sub(t) > window_secs)
            .is_some()
        {
            count -= 1;
        }
        best = best.max(count);
    }
    best as u64
}

fn active_span_secs(timestamps: &mut [u64], gap_cap_secs: u64) -> f64 {
    if timestamps.len() < 2 {
        return 0.0;
    }
    timestamps.sort_unstable();
    let mut total = 0u64;
    for &[start, end] in timestamps.array_windows::<2>() {
        total += end.saturating_sub(start).min(gap_cap_secs);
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

    fn mk_item(id: &str, state: ItemState, after: Vec<&str>) -> QueueItem {
        QueueItem {
            id: id.into(),
            slug: id.into(),
            sha: format!("{id}-sha"),
            branch: id.into(),
            ref_name: format!("refs/mq/queue/{id}"),
            priority: Priority::Normal,
            after: after.into_iter().map(ToOwned::to_owned).collect(),
            submitted_at: 100,
            state,
            landed_sha: None,
            finished_at: Some(110),
            verify_secs: Some(1.0),
            failure_summary: None,
            repro_cmd: None,
            submitted_by: None,
            session: None,
            base_sha: None,
            lease_id: None,
            task_id: None,
            title: None,
            impact: None,
            owner: None,
            owner_expires_at: None,
            owner_transfers: 0,
            group: None,
            origin_session: None,
            lease_generation: None,
            dispatch_until: None,
            replaced_by: None,
            author_family: None,
            author_model: None,
            traceparent: None,
        }
    }

    #[test]
    fn cancelled_items_excluded_from_stats_and_next_action() {
        let state = QueueState {
            repo_name: "demo".into(),
            target_branch: "main".into(),
            target_sha: "abc".into(),
            paused: false,
            daemon_pid: None,
            batch_counter: 1,
            consecutive_failures: 0,
            effective_batch_size: 4,
            updated_at: 110,
            active_batch: None,
            last_bisect_tree: None,
            lifetime_landed: 0,
            lifetime_quarantined: 0,
            lifetime_conflicts: 0,
            lifetime_gate_failures: 0,
            failure_receipts: Vec::new(),
            replacements: std::collections::BTreeMap::new(),
            items: vec![
                mk_item("ok-1", ItemState::Landed, vec![]),
                mk_item("c-1", ItemState::Quarantined(QuarantineReason::Cancelled), vec![]),
                mk_item("c-2", ItemState::Quarantined(QuarantineReason::Cancelled), vec![]),
            ],
        };
        let stats = state.compute_stats();
        assert_eq!(stats.landed, 1);
        assert_eq!(stats.quarantined, 0);
        assert_eq!(stats.gate_failure_count, 0);
        assert_eq!(stats.failure_rate, 0.0);
        assert!(
            !state.next_action().contains("quarantined"),
            "next_action={}",
            state.next_action()
        );
    }

    #[test]
    fn prune_cancelled_respects_watchers_and_live_dependents() {
        let mut state = QueueState {
            items: vec![
                mk_item("c_free", ItemState::Quarantined(QuarantineReason::Cancelled), vec![]),
                mk_item("c_watched", ItemState::Quarantined(QuarantineReason::Cancelled), vec![]),
                mk_item("c_dep", ItemState::Quarantined(QuarantineReason::Cancelled), vec![]),
                mk_item("child", ItemState::Queued, vec!["c_dep"]),
            ],
            ..Default::default()
        };

        let pruned1 = state.prune_cancelled_items(|id| id == "c_watched");
        assert_eq!(pruned1, 1);
        let ids1: Vec<&str> = state.items.iter().map(|i| i.id.as_str()).collect();
        assert_eq!(ids1, vec!["c_watched", "c_dep", "child"]);

        // Once watcher exits and child resolves to DepFailed, both remaining cancelled items prune.
        state.items.iter_mut().find(|i| i.id == "child").unwrap().state =
            ItemState::Quarantined(QuarantineReason::DepFailed);
        let pruned2 = state.prune_cancelled_items(|_| false);
        assert_eq!(pruned2, 2);
        let ids2: Vec<&str> = state.items.iter().map(|i| i.id.as_str()).collect();
        assert_eq!(ids2, vec!["child"]);
    }

    #[test]
    fn lifetime_failure_counters_survive_prune() {
        let mut state = QueueState {
            batch_counter: 2,
            lifetime_quarantined: 2,
            lifetime_conflicts: 1,
            lifetime_gate_failures: 1,
            items: vec![
                mk_item("ok-1", ItemState::Landed, vec![]),
                mk_item("c-1", ItemState::Quarantined(QuarantineReason::Cancelled), vec![]),
            ],
            ..Default::default()
        };
        let pruned = state.prune_cancelled_items(|_| false);
        assert_eq!(pruned, 1);
        let stats = state.compute_stats();
        assert_eq!(stats.quarantined, 0);
        assert_eq!(stats.landed, 1);
        assert_eq!(stats.conflict_count, 1);
        assert_eq!(stats.gate_failure_count, 1);
        assert!((stats.failure_rate - (2.0 / 3.0)).abs() < 1e-9);
    }
}

/// Flattened compatibility keys share a single value, even in legacy lease metadata.
pub mod group_keys {
    use serde::{de::Error, ser::SerializeMap, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(group: &Option<String>, s: S) -> Result<S::Ok, S::Error> {
        let mut map = s.serialize_map(None)?;
        if let Some(value) = group {
            map.serialize_entry("group", value)?;
            map.serialize_entry("card", value)?;
        }
        map.end()
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
        struct Keys;
        impl<'de> serde::de::Visitor<'de> for Keys {
            type Value = Option<String>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("group or card metadata")
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                mut map: M,
            ) -> Result<Self::Value, M::Error> {
                let mut seen = None;
                while let Some(key) = map.next_key::<String>()? {
                    if matches!(key.as_str(), "group" | "card") {
                        let value = map.next_value::<Option<String>>()?;
                        if seen.as_ref().is_some_and(|prev| prev != &value) {
                            return Err(M::Error::custom("conflicting group/card values"));
                        }
                        seen = Some(value);
                    } else {
                        map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(seen.flatten())
            }
        }
        d.deserialize_map(Keys)
    }
}

/// Scheduler lane for per-lane Google SRE 4 Golden Signals (Latency, Traffic, Errors, Saturation).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaneKind {
    FastScoped,
    HeavyScoped,
    Barrier,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LaneStats {
    pub batches: u64,
    pub merged_prs: u64,
    pub failed_batches: u64,
    pub verify_secs_sum: f64,
    pub wait_secs_sum: f64,
}

impl LaneStats {
    pub fn avg_verify_secs(&self) -> f64 {
        if self.batches == 0 {
            0.0
        } else {
            self.verify_secs_sum / self.batches as f64
        }
    }

    pub fn avg_wait_secs(&self) -> f64 {
        if self.batches == 0 {
            0.0
        } else {
            self.wait_secs_sum / self.batches as f64
        }
    }
}

/// Per-lane SRE Golden Signals persisted/displayed by `git-mq`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LaneGoldenMetrics {
    pub fast: LaneStats,
    pub heavy: LaneStats,
    pub barrier: LaneStats,
    /// Fast-lane batches that exceeded `false_fast_threshold_secs` (default 60s),
    /// indicating early cutoff did not fire as expected.
    pub false_fast_batches: u64,
    /// Items promoted via `SeedTier::Overdue` (starvation saturation alarm).
    pub overdue_promotions: u64,
}

impl LaneGoldenMetrics {
    pub fn record_batch(
        &mut self,
        lane: LaneKind,
        merged_prs: u64,
        failed: bool,
        verify_secs: f64,
        wait_secs: f64,
        overdue_promoted: bool,
    ) {
        if overdue_promoted {
            self.overdue_promotions += 1;
        }
        if lane == LaneKind::FastScoped && verify_secs > 60.0 {
            self.false_fast_batches += 1;
        }
        let slot = match lane {
            LaneKind::FastScoped => &mut self.fast,
            LaneKind::HeavyScoped => &mut self.heavy,
            LaneKind::Barrier => &mut self.barrier,
        };
        slot.batches += 1;
        slot.merged_prs += merged_prs;
        if failed {
            slot.failed_batches += 1;
        }
        slot.verify_secs_sum += verify_secs;
        slot.wait_secs_sum += wait_secs;
    }

    pub fn fast_lane_share(&self) -> f64 {
        let total = self.fast.merged_prs + self.heavy.merged_prs + self.barrier.merged_prs;
        if total == 0 {
            0.0
        } else {
            self.fast.merged_prs as f64 / total as f64
        }
    }

    pub fn format_summary(&self) -> String {
        format!(
            "lanes: fast={:.1}s ({:.0}% PRs, false_fast={}) heavy={:.1}s barrier={:.1}s overdue={}",
            self.fast.avg_verify_secs(),
            self.fast_lane_share() * 100.0,
            self.false_fast_batches,
            self.heavy.avg_verify_secs(),
            self.barrier.avg_verify_secs(),
            self.overdue_promotions,
        )
    }
}

#[cfg(test)]
mod lane_golden_metrics_tests {
    use super::*;

    #[test]
    fn records_four_golden_signals_and_false_fast_alarm() {
        let mut m = LaneGoldenMetrics::default();
        m.record_batch(LaneKind::FastScoped, 4, false, 18.5, 2.0, false);
        m.record_batch(LaneKind::FastScoped, 2, false, 75.0, 3.0, false); // false-fast (>60s)
        m.record_batch(LaneKind::HeavyScoped, 4, true, 120.3, 45.0, true); // overdue promotion

        assert_eq!(m.false_fast_batches, 1);
        assert_eq!(m.overdue_promotions, 1);
        assert_eq!(m.heavy.failed_batches, 1);
        assert!((m.fast_lane_share() - 0.6).abs() < 1e-6);
        let s = m.format_summary();
        assert!(s.contains("false_fast=1"));
        assert!(s.contains("overdue=1"));
        assert!(s.contains("60% PRs"));
    }
}
