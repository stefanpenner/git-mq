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
        let mut wait_sum = 0.0f64;
        let mut wait_n = 0u64;
        let mut verify_sum = 0.0f64;
        let mut verify_n = 0u64;
        let mut min_ts = u64::MAX;
        let mut max_ts = 0u64;

        for item in &self.items {
            min_ts = min_ts.min(item.submitted_at);
            max_ts = max_ts.max(item.submitted_at);
            if let Some(fin) = item.finished_at {
                max_ts = max_ts.max(fin);
                let wait = fin.saturating_sub(item.submitted_at) as f64;
                wait_sum += wait;
                wait_n += 1;
            }
            if let Some(v) = item.verify_secs {
                verify_sum += v;
                verify_n += 1;
            }
            match item.state {
                ItemState::Landed => landed += 1,
                ItemState::Quarantined(QuarantineReason::RebaseConflict) => {
                    quarantined += 1;
                    conflicts += 1;
                }
                ItemState::Quarantined(_) => quarantined += 1,
                ItemState::Queued | ItemState::Testing => {}
            }
        }

        let resolved = landed + quarantined;
        let failure_rate = if resolved > 0 {
            quarantined as f64 / resolved as f64
        } else {
            0.0
        };
        let conflict_rate = if resolved > 0 {
            conflicts as f64 / resolved as f64
        } else {
            0.0
        };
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

        StatsSummary {
            total_submitted: self.items.len() as u64,
            landed,
            quarantined,
            conflict_count: conflicts,
            avg_queue_wait_secs: if wait_n > 0 { wait_sum / wait_n as f64 } else { 0.0 },
            avg_verify_secs: if verify_n > 0 {
                verify_sum / verify_n as f64
            } else {
                0.0
            },
            failure_rate,
            conflict_rate,
            landed_per_hr,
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
