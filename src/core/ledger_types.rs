//! Pure sans-IO serialization, `QueueDelta`, CRC32, and SRE Golden Signals helpers for `Ledger`.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

use crate::core::ledger::PhaseCounts;
use crate::core::state::{ActiveBatch, BisectNode, FailureReceipt, ItemState, QueueItem, QueueState};

pub const KEEP_RECENT_LANDED_FULL: usize = 64;
pub const MAX_REAPED_TOMBSTONES: usize = 128;
pub const MAX_LANDED_TOMBSTONES: usize = 256;
pub const MAX_LATENCY_SAMPLES: usize = 256;

/// Compact tombstone for historical `Landed` `QueueItem`s (> `KEEP_RECENT_LANDED_FULL` old).
/// Preserves every field read by `compute_stats()`, `DepResolver`, `watch`, and `git mq who`
/// in ~110 bytes instead of ~820 bytes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LandedTombstone {
    #[serde(rename = "i")]
    pub id: String,
    #[serde(rename = "s")]
    pub sha: String,
    #[serde(rename = "l", default, skip_serializing_if = "Option::is_none")]
    pub landed_sha: Option<String>,
    #[serde(rename = "t")]
    pub submitted_at: u64,
    #[serde(rename = "f", default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<u64>,
    #[serde(rename = "v", default, skip_serializing_if = "Option::is_none")]
    pub verify_secs: Option<f64>,
    #[serde(rename = "w", default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    #[serde(rename = "g", default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(rename = "o", default, skip_serializing_if = "Option::is_none")]
    pub origin_session: Option<String>,
    #[serde(rename = "af", default, skip_serializing_if = "Option::is_none")]
    pub author_family: Option<crate::core::state::AuthorFamily>,
    #[serde(rename = "am", default, skip_serializing_if = "Option::is_none")]
    pub author_model: Option<String>,
}

impl LandedTombstone {
    pub fn from_item(it: &QueueItem) -> Self {
        Self {
            id: it.id.clone(),
            sha: it.sha.clone(),
            landed_sha: it.landed_sha.clone(),
            submitted_at: it.submitted_at,
            finished_at: it.finished_at,
            verify_secs: it.verify_secs,
            lease_id: it.lease_id.clone(),
            group: it.group.clone(),
            origin_session: it.origin_session.clone(),
            author_family: it.author_family,
            author_model: it.author_model.clone(),
        }
    }

    pub fn to_item(&self) -> QueueItem {
        QueueItem {
            id: self.id.clone(),
            slug: String::new(),
            sha: self.sha.clone(),
            branch: String::new(),
            ref_name: String::new(),
            priority: crate::core::state::Priority::Normal,
            after: Vec::new(),
            submitted_at: self.submitted_at,
            state: ItemState::Landed,
            landed_sha: self.landed_sha.clone(),
            finished_at: self.finished_at,
            verify_secs: self.verify_secs,
            failure_summary: None,
            repro_cmd: None,
            submitted_by: None,
            author_family: self.author_family,
            author_model: self.author_model.clone(),
            session: None,
            base_sha: None,
            lease_id: self.lease_id.clone(),
            group: self.group.clone(),
            origin_session: self.origin_session.clone(),
            lease_generation: None,
            dispatch_until: None,
            task_id: None,
            title: None,
            impact: None,
            owner: None,
            owner_expires_at: None,
            owner_transfers: 0,
            replaced_by: None,
            traceparent: None,
        }
    }
}

/// Split old `Landed` items out of `QueueState` into compact [`LandedTombstone`]s while
/// keeping all active items, the most recent `KEEP_RECENT_LANDED_FULL` landed items verbatim,
/// and bounding `tombstones` to `MAX_LANDED_TOMBSTONES` (preserving `qs.lifetime_landed`).
pub fn compact_queue_state_landed(
    qs: &mut QueueState,
    tombstones: &mut Vec<LandedTombstone>,
) {
    let mut landed_indices: Vec<usize> = qs
        .items
        .iter()
        .enumerate()
        .filter(|(_, it)| matches!(it.state, ItemState::Landed))
        .map(|(idx, _)| idx)
        .collect();
    if landed_indices.len() > KEEP_RECENT_LANDED_FULL {
        let compact_n = landed_indices.len() - KEEP_RECENT_LANDED_FULL;
        let to_compact: HashSet<usize> = landed_indices.drain(0..compact_n).collect();
        let existing_ids: HashSet<String> = tombstones.iter().map(|t| t.id.clone()).collect();
        let mut kept = Vec::with_capacity(qs.items.len() - to_compact.len());
        for (idx, item) in qs.items.drain(..).enumerate() {
            if to_compact.contains(&idx) {
                if !existing_ids.contains(&item.id) {
                    tombstones.push(LandedTombstone::from_item(&item));
                }
            } else {
                kept.push(item);
            }
        }
        qs.items = kept;
    }
    let remaining_landed = qs
        .items
        .iter()
        .filter(|it| matches!(it.state, ItemState::Landed))
        .count();
    qs.lifetime_landed = qs
        .lifetime_landed
        .max((remaining_landed + tombstones.len()) as u64);

    if tombstones.len() > MAX_LANDED_TOMBSTONES {
        let mut protected: HashSet<String> = HashSet::new();
        for it in &qs.items {
            if !matches!(it.state, ItemState::Landed) {
                for dep in &it.after {
                    protected.insert(dep.clone());
                }
            }
        }
        for target in qs.replacements.values() {
            protected.insert(target.clone());
        }
        let mut kept_protected = Vec::new();
        let mut unprotected = Vec::new();
        for t in tombstones.drain(..) {
            if protected.contains(&t.id) {
                kept_protected.push(t);
            } else {
                unprotected.push(t);
            }
        }
        unprotected.sort_by(|a, b| {
            let ta = a.finished_at.unwrap_or(a.submitted_at);
            let tb = b.finished_at.unwrap_or(b.submitted_at);
            tb.cmp(&ta).then_with(|| b.id.cmp(&a.id))
        });
        unprotected.truncate(MAX_LANDED_TOMBSTONES);
        unprotected.reverse();
        kept_protected.extend(unprotected);
        *tombstones = kept_protected;
    }
}

/// Materialize a complete `QueueState` by prepending `landed_tombstones` ahead of `qs.items`.
pub fn hydrate_queue_state(qs: &QueueState, tombstones: &[LandedTombstone]) -> QueueState {
    if tombstones.is_empty() {
        return qs.clone();
    }
    let live_ids: HashSet<&str> = qs.items.iter().map(|i| i.id.as_str()).collect();
    let mut items = Vec::with_capacity(tombstones.len() + qs.items.len());
    for tomb in tombstones {
        if !live_ids.contains(tomb.id.as_str()) {
            items.push(tomb.to_item());
        }
    }
    items.extend(qs.items.iter().cloned());
    let mut out = qs.clone();
    out.items = items;
    out
}

/// Inline IEEE 802.3 CRC32 (polynomial 0xEDB88320). Zero external dependencies.
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in bytes {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerSreCounters {
    #[serde(default)]
    pub ops_total: BTreeMap<String, u64>,
    #[serde(default)]
    pub rejects_total: BTreeMap<String, u64>,
    #[serde(default)]
    pub wt_upserts_total: u64,
    #[serde(default)]
    pub wake_writes_total: u64,
    #[serde(default)]
    pub compactions_total: u64,
    #[serde(default)]
    pub torn_tails_repaired: u64,
    #[serde(default)]
    pub crash_cleanups_reconciled: u64,
    #[serde(default)]
    pub main_stale_leases: u64,
    #[serde(default)]
    pub apply_us_samples: Vec<u64>,
    #[serde(default)]
    pub read_us_samples: Vec<u64>,
    #[serde(default)]
    pub lock_wait_us_samples: Vec<u64>,
}

pub fn push_sample(buf: &mut Vec<u64>, value: u64) {
    if buf.len() >= MAX_LATENCY_SAMPLES {
        let drop_n = buf.len() + 1 - MAX_LATENCY_SAMPLES;
        buf.drain(0..drop_n);
    }
    buf.push(value);
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsLatencyDist {
    pub count: usize,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
}

pub fn compute_us_dist(samples: &[u64]) -> UsLatencyDist {
    if samples.is_empty() {
        return UsLatencyDist::default();
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let idx = |pct: usize| -> usize {
        let n = sorted.len();
        ((n.saturating_sub(1)) * pct) / 100
    };
    UsLatencyDist {
        count: sorted.len(),
        p50_us: sorted[idx(50)],
        p95_us: sorted[idx(95)],
        p99_us: sorted[idx(99)],
        max_us: *sorted.last().unwrap_or(&0),
    }
}

/// 4 Google SRE Golden Signals snapshot for `Ledger`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LedgerGoldenSignals {
    pub latency: LedgerLatencySignals,
    pub traffic: LedgerTrafficSignals,
    pub errors: LedgerErrorSignals,
    pub saturation: LedgerSaturationSignals,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerLatencySignals {
    pub apply_us: UsLatencyDist,
    pub read_us: UsLatencyDist,
    pub lock_wait_us: UsLatencyDist,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerTrafficSignals {
    pub seq: u64,
    pub ops_total: BTreeMap<String, u64>,
    pub wt_upserts_total: u64,
    pub wake_writes_total: u64,
    pub compactions_total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerErrorSignals {
    pub rejects_total: BTreeMap<String, u64>,
    pub torn_tails_repaired: u64,
    pub crash_cleanups_reconciled: u64,
    pub main_stale_leases: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LedgerSaturationSignals {
    pub log_bytes: u64,
    pub compact_threshold_bytes: u64,
    pub log_fill_ratio: f64,
    pub live_wt_leases: usize,
    pub reaped_tombstones: usize,
    pub phase_counts: PhaseCounts,
    pub max_active_overtakes: u8,
}

/// Non-item scalar/header fields of `QueueState` included in `O(1)` `QueueDelta` frames.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueueHeader {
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacements: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_receipts: Option<Vec<FailureReceipt>>,
}

impl QueueHeader {
    pub fn from_state_diff(prev: Option<&QueueState>, s: &QueueState) -> Self {
        let replacements = match prev {
            Some(p) if p.replacements == s.replacements => None,
            _ => Some(s.replacements.clone()),
        };
        let failure_receipts = match prev {
            Some(p) if p.failure_receipts == s.failure_receipts => None,
            _ => Some(s.failure_receipts.clone()),
        };
        Self {
            repo_name: s.repo_name.clone(),
            target_branch: s.target_branch.clone(),
            target_sha: s.target_sha.clone(),
            paused: s.paused,
            daemon_pid: s.daemon_pid,
            batch_counter: s.batch_counter,
            consecutive_failures: s.consecutive_failures,
            effective_batch_size: s.effective_batch_size,
            updated_at: s.updated_at,
            active_batch: s.active_batch.clone(),
            last_bisect_tree: s.last_bisect_tree.clone(),
            lifetime_landed: s.lifetime_landed,
            lifetime_quarantined: s.lifetime_quarantined,
            lifetime_conflicts: s.lifetime_conflicts,
            lifetime_gate_failures: s.lifetime_gate_failures,
            replacements,
            failure_receipts,
        }
    }

    pub fn apply_to(&self, s: &mut QueueState) {
        s.repo_name = self.repo_name.clone();
        s.target_branch = self.target_branch.clone();
        s.target_sha = self.target_sha.clone();
        s.paused = self.paused;
        s.daemon_pid = self.daemon_pid;
        s.batch_counter = self.batch_counter;
        s.consecutive_failures = self.consecutive_failures;
        s.effective_batch_size = self.effective_batch_size;
        s.updated_at = self.updated_at;
        s.active_batch = self.active_batch.clone();
        s.last_bisect_tree = self.last_bisect_tree.clone();
        s.lifetime_landed = self.lifetime_landed;
        s.lifetime_quarantined = self.lifetime_quarantined;
        s.lifetime_conflicts = self.lifetime_conflicts;
        s.lifetime_gate_failures = self.lifetime_gate_failures;
        if let Some(ref reps) = self.replacements {
            s.replacements = reps.clone();
        }
        if let Some(ref recs) = self.failure_receipts {
            s.failure_receipts = recs.clone();
        }
    }
}

pub fn apply_queue_delta(
    qs: &mut QueueState,
    header: &QueueHeader,
    upserted: Vec<QueueItem>,
    removed: &[String],
) {
    header.apply_to(qs);
    if !removed.is_empty() {
        let rm: HashSet<&str> = removed.iter().map(String::as_str).collect();
        qs.items.retain(|it| !rm.contains(it.id.as_str()));
    }
    if !upserted.is_empty() {
        let mut idx: HashMap<String, usize> = qs
            .items
            .iter()
            .enumerate()
            .map(|(i, it)| (it.id.clone(), i))
            .collect();
        for item in upserted {
            if let Some(&pos) = idx.get(&item.id) {
                qs.items[pos] = item;
            } else {
                let pos = qs.items.len();
                idx.insert(item.id.clone(), pos);
                qs.items.push(item);
            }
        }
    }
}

pub fn compute_queue_delta(
    before: Option<&QueueState>,
    after: &QueueState,
) -> (Vec<QueueItem>, Vec<String>) {
    let Some(prev) = before else {
        return (after.items.clone(), Vec::new());
    };
    let prev_map: HashMap<&str, &QueueItem> =
        prev.items.iter().map(|i| (i.id.as_str(), i)).collect();
    let after_ids: HashSet<&str> = after.items.iter().map(|i| i.id.as_str()).collect();
    let mut upserted = Vec::new();
    for item in &after.items {
        if prev_map.get(item.id.as_str()) != Some(&item) {
            upserted.push(item.clone());
        }
    }
    let removed: Vec<String> = prev
        .items
        .iter()
        .filter(|i| !after_ids.contains(i.id.as_str()))
        .map(|i| i.id.clone())
        .collect();
    (upserted, removed)
}

/// True when `prev` and `after` have identical persisted queue metadata (ignoring `updated_at`).
pub fn queue_header_unchanged(prev: &QueueState, after: &QueueState) -> bool {
    prev.repo_name == after.repo_name
        && prev.target_branch == after.target_branch
        && prev.target_sha == after.target_sha
        && prev.paused == after.paused
        && prev.daemon_pid == after.daemon_pid
        && prev.batch_counter == after.batch_counter
        && prev.consecutive_failures == after.consecutive_failures
        && prev.effective_batch_size == after.effective_batch_size
        && prev.active_batch == after.active_batch
        && prev.last_bisect_tree == after.last_bisect_tree
        && prev.lifetime_landed == after.lifetime_landed
        && prev.lifetime_quarantined == after.lifetime_quarantined
        && prev.lifetime_conflicts == after.lifetime_conflicts
        && prev.lifetime_gate_failures == after.lifetime_gate_failures
        && prev.replacements == after.replacements
        && prev.failure_receipts == after.failure_receipts
}

pub fn item_phase_label(state: &ItemState) -> &'static str {
    match state {
        ItemState::Queued => "queued",
        ItemState::Testing => "testing",
        ItemState::Landed => "landed",
        ItemState::Quarantined(r) if r.is_cancellation() => "cancelled",
        ItemState::Quarantined(_) => "failed",
    }
}
