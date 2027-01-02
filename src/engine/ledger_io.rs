//! Single-file CRC-framed append-only `ledger.log` store, incremental tail reader,
//! per-task `wake/<id>` doorbells, forced legacy migration, and the 4 Google SRE Golden Signals.
//!
//! Frame layout (zero external crates):
//!   `[len: u32 LE][crc32: u32 LE][utf-8 json bytes]`
//!
//! Sole source of truth: `<git-common-dir>/mq/ledger.log`.
//! Legacy files (`state.json`, `leases/*.json`, `failures/*.json`) are imported once on
//! upgrade and deleted.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use crate::core::failure::FailureReport;
use crate::core::ledger::{step, Cmd, Delta, Ledger, PhaseCounts, Reject};
pub use crate::core::ledger_types::{
    crc32, LedgerErrorSignals, LedgerGoldenSignals, LedgerLatencySignals, LedgerSaturationSignals,
    LedgerSreCounters, LedgerTrafficSignals, QueueHeader, UsLatencyDist,
};
use crate::core::ledger_types::{
    apply_queue_delta, compact_queue_state_landed, compute_queue_delta, compute_us_dist,
    hydrate_queue_state, item_phase_label, push_sample, LandedTombstone, KEEP_RECENT_LANDED_FULL,
    MAX_LANDED_TOMBSTONES, MAX_REAPED_TOMBSTONES,
};
use crate::core::state::{ItemState, QueueItem, QueueState};
use crate::engine::claim::ClaimLease;
use crate::engine::lock::{write_atomic, MqPaths};
use crate::engine::wt::{LeaseState, WorktreeLease};

pub const DEFAULT_COMPACT_THRESHOLD_BYTES: u64 = 512 * 1024;
const KEEP_RECENT_REAPED_FULL: usize = 32;

/// Compact tombstone retained for old `Reaped` worktree leases after compaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReapedTombstone {
    #[serde(rename = "g", alias = "generation")]
    pub generation: u64,
    #[serde(rename = "l", alias = "landed")]
    pub landed: bool,
    #[serde(
        rename = "i",
        alias = "submitted_item_id",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub submitted_item_id: Option<String>,
    #[serde(rename = "u", alias = "updated_at", default)]
    pub updated_at: u64,
}

impl ReapedTombstone {
    fn from_lease(l: &WorktreeLease) -> Self {
        Self {
            generation: l.generation,
            landed: l.landed,
            submitted_item_id: l.submitted_item_id.clone(),
            updated_at: l.updated_at,
        }
    }

    fn to_minimal_lease(&self, name: &str) -> WorktreeLease {
        WorktreeLease {
            name: name.to_string(),
            path: String::new(),
            branch: String::new(),
            state: LeaseState::Reaped,
            landed: self.landed,
            archived: false,
            from: Vec::new(),
            deps: Vec::new(),
            locks: Vec::new(),
            owner: None,
            session: None,
            origin_session: None,
            pid: None,
            pid_start: None,
            generation: self.generation,
            created_at: self.updated_at,
            updated_at: self.updated_at,
            expires_at: self.updated_at,
            submitted_item_id: self.submitted_item_id.clone(),
            submitted_sha: None,
            failure_id: None,
            archive_ref: None,
            slot: None,
            alias_path: None,
            meta: Default::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
pub enum LedgerFrame {
    Snapshot {
        ledger: Ledger,
        wt_leases: BTreeMap<String, WorktreeLease>,
        #[serde(default)]
        reaped_tombstones: BTreeMap<String, ReapedTombstone>,
        #[serde(default)]
        reaped_generation_floor: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        queue_state: Option<Box<QueueState>>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        landed_tombstones: Vec<LandedTombstone>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        failures: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        claims: BTreeMap<String, ClaimLease>,
        #[serde(default)]
        sre: Box<LedgerSreCounters>,
    },
    Delta {
        delta: Delta,
        #[serde(default)]
        apply_us: u64,
        #[serde(default)]
        lock_wait_us: u64,
    },
    QueueDelta {
        header: Box<QueueHeader>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        upserted: Vec<QueueItem>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        removed: Vec<String>,
        #[serde(default)]
        apply_us: u64,
        #[serde(default)]
        lock_wait_us: u64,
    },
    SubmitCommit {
        header: Box<QueueHeader>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        upserted: Vec<QueueItem>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        removed: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        wt_upserts: Vec<WorktreeLease>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        remove_failures: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        remove_claims: Vec<String>,
        #[serde(default)]
        apply_us: u64,
    },
    WtUpsert {
        lease: Box<WorktreeLease>,
        #[serde(default)]
        apply_us: u64,
    },
    FailureUpsert {
        id: String,
        json: String,
    },
    FailureRemove {
        id: String,
    },
    ClaimUpsert {
        claim: ClaimLease,
        #[serde(default)]
        apply_us: u64,
    },
    ClaimRemove {
        id: String,
    },
    SreEvent {
        kind: String,
        #[serde(default)]
        detail: Option<String>,
        #[serde(default)]
        value: u64,
    },
}

/// Authoritative in-memory image reconstructed from `ledger.log`.
#[derive(Debug, Clone, Default)]
pub struct LedgerImage {
    pub ledger: Ledger,
    pub wt_leases: BTreeMap<String, WorktreeLease>,
    pub reaped_tombstones: BTreeMap<String, ReapedTombstone>,
    pub reaped_generation_floor: u64,
    pub queue_state: Option<QueueState>,
    pub landed_tombstones: Vec<LandedTombstone>,
    pub failures: BTreeMap<String, String>,
    pub claims: BTreeMap<String, ClaimLease>,
    pub sre: LedgerSreCounters,
}

impl LedgerImage {
    pub fn apply_frame(&mut self, frame: LedgerFrame) {
        match frame {
            LedgerFrame::Snapshot {
                ledger,
                wt_leases,
                reaped_tombstones,
                reaped_generation_floor,
                queue_state,
                landed_tombstones,
                failures,
                claims,
                sre,
            } => {
                self.ledger = ledger;
                self.wt_leases = wt_leases;
                self.reaped_tombstones = reaped_tombstones;
                self.reaped_generation_floor = reaped_generation_floor;
                self.queue_state = queue_state.map(|q| *q);
                self.landed_tombstones = landed_tombstones;
                self.failures = failures;
                self.claims = claims;
                self.sre = *sre;
            }
            LedgerFrame::Delta {
                delta,
                apply_us,
                lock_wait_us,
            } => {
                *self.sre.ops_total.entry(delta.op.clone()).or_insert(0) += 1;
                record_lat(&mut self.sre, apply_us, lock_wait_us);
                self.ledger.apply(&delta);
            }
            LedgerFrame::QueueDelta {
                header,
                upserted,
                removed,
                apply_us,
                lock_wait_us,
            } => {
                let qs = self.queue_state.get_or_insert_with(QueueState::default);
                apply_queue_delta(qs, &header, upserted, &removed);
                self.ledger.seq = self.ledger.seq.saturating_add(1);
                *self.sre.ops_total.entry("queue_delta".into()).or_insert(0) += 1;
                record_lat(&mut self.sre, apply_us, lock_wait_us);
            }
            LedgerFrame::SubmitCommit {
                header,
                upserted,
                removed,
                wt_upserts,
                remove_failures,
                remove_claims,
                apply_us,
            } => {
                let qs = self.queue_state.get_or_insert_with(QueueState::default);
                apply_queue_delta(qs, &header, upserted, &removed);
                for lease in wt_upserts {
                    self.reaped_tombstones.remove(&lease.name);
                    self.wt_leases.insert(lease.name.clone(), lease);
                    self.sre.wt_upserts_total += 1;
                }
                for id in remove_failures {
                    self.failures.remove(&id);
                }
                for id in remove_claims {
                    self.claims.remove(&id);
                }
                self.ledger.seq = self.ledger.seq.saturating_add(1);
                *self.sre.ops_total.entry("submit_commit".into()).or_insert(0) += 1;
                record_lat(&mut self.sre, apply_us, 0);
            }
            LedgerFrame::WtUpsert { lease, apply_us } => {
                let lease = *lease;
                self.reaped_tombstones.remove(&lease.name);
                self.wt_leases.insert(lease.name.clone(), lease);
                self.ledger.seq = self.ledger.seq.saturating_add(1);
                self.sre.wt_upserts_total += 1;
                record_lat(&mut self.sre, apply_us, 0);
            }
            LedgerFrame::FailureUpsert { id, json } => {
                self.failures.insert(id, json);
                self.ledger.seq = self.ledger.seq.saturating_add(1);
                *self.sre.ops_total.entry("failure_upsert".into()).or_insert(0) += 1;
            }
            LedgerFrame::FailureRemove { id } => {
                self.failures.remove(&id);
                self.ledger.seq = self.ledger.seq.saturating_add(1);
            }
            LedgerFrame::ClaimUpsert { claim, apply_us } => {
                self.claims.insert(claim.item_id.clone(), claim);
                self.ledger.seq = self.ledger.seq.saturating_add(1);
                *self.sre.ops_total.entry("claim".into()).or_insert(0) += 1;
                record_lat(&mut self.sre, apply_us, 0);
            }
            LedgerFrame::ClaimRemove { id } => {
                self.claims.remove(&id);
                self.ledger.seq = self.ledger.seq.saturating_add(1);
            }
            LedgerFrame::SreEvent {
                kind,
                detail,
                value,
            } => apply_sre_event(&mut self.sre, &kind, detail, value),
        }
    }

    pub fn compact_in_place(&mut self) {
        let mut referenced: HashSet<String> = HashSet::new();
        for l in self.wt_leases.values() {
            if l.state != LeaseState::Reaped {
                referenced.extend(l.deps.iter().cloned());
            }
        }
        if let Some(ref qs) = self.queue_state {
            for it in qs.items.iter().filter(|i| !matches!(i.state, ItemState::Landed)) {
                referenced.extend(it.lease_id.iter().cloned());
                referenced.extend(it.after.iter().cloned());
            }
            for r in &qs.failure_receipts {
                referenced.extend(r.lease_id.iter().cloned());
            }
        }
        let mut reaped_candidates: Vec<(u64, String)> = self
            .wt_leases
            .values()
            .filter(|l| l.state == LeaseState::Reaped && !referenced.contains(&l.name))
            .map(|l| (l.updated_at, l.name.clone()))
            .collect();
        if reaped_candidates.len() > KEEP_RECENT_REAPED_FULL {
            reaped_candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            for (_, name) in reaped_candidates.into_iter().skip(KEEP_RECENT_REAPED_FULL) {
                if let Some(old) = self.wt_leases.remove(&name) {
                    self.reaped_tombstones
                        .insert(name, ReapedTombstone::from_lease(&old));
                }
            }
        }
        if self.reaped_tombstones.len() > MAX_REAPED_TOMBSTONES {
            let mut evictable: Vec<(u64, String)> = self
                .reaped_tombstones
                .iter()
                .filter(|(name, _)| !referenced.contains(*name))
                .map(|(name, t)| (t.updated_at, name.clone()))
                .collect();
            if evictable.len() > MAX_REAPED_TOMBSTONES {
                evictable.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
                for (_, name) in evictable.into_iter().skip(MAX_REAPED_TOMBSTONES) {
                    if let Some(tomb) = self.reaped_tombstones.remove(&name) {
                        self.reaped_generation_floor =
                            self.reaped_generation_floor.max(tomb.generation);
                    }
                }
            }
        }
        if let Some(ref mut qs) = self.queue_state {
            compact_queue_state_landed(qs, &mut self.landed_tombstones);
        }
        self.sre.compactions_total += 1;
    }

    pub fn hydrated_queue_state(&self) -> Option<QueueState> {
        self.queue_state
            .as_ref()
            .map(|qs| hydrate_queue_state(qs, &self.landed_tombstones))
    }

    pub fn all_wt_leases(&self) -> Vec<WorktreeLease> {
        let mut out = Vec::with_capacity(self.wt_leases.len() + self.reaped_tombstones.len());
        for l in self.wt_leases.values() {
            out.push(l.clone());
        }
        for (name, tomb) in &self.reaped_tombstones {
            if !self.wt_leases.contains_key(name) {
                out.push(tomb.to_minimal_lease(name));
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn get_wt_lease(&self, name: &str) -> Option<WorktreeLease> {
        if let Some(l) = self.wt_leases.get(name) {
            return Some(l.clone());
        }
        self.reaped_tombstones
            .get(name)
            .map(|t| t.to_minimal_lease(name))
    }

    pub fn effective_phase_counts(&self) -> PhaseCounts {
        if !self.ledger.leases.is_empty() {
            return self.ledger.phase_counts();
        }
        let mut c = PhaseCounts::default();
        for l in self.wt_leases.values() {
            match l.state {
                LeaseState::Active => c.working += 1,
                LeaseState::Claimable => c.abandoned += 1,
                LeaseState::Reaped if l.archived => c.closed_archived += 1,
                _ => {}
            }
        }
        let mut landed_in_qs = 0usize;
        if let Some(ref qs) = self.queue_state {
            for it in &qs.items {
                match &it.state {
                    ItemState::Queued => c.queued += 1,
                    ItemState::Testing => c.testing += 1,
                    ItemState::Landed => landed_in_qs += 1,
                    ItemState::Quarantined(r) if r.is_cancellation() => c.closed_cancelled += 1,
                    ItemState::Quarantined(_) => c.failed += 1,
                }
            }
            c.closed_landed = (landed_in_qs + self.landed_tombstones.len())
                .max(qs.lifetime_landed as usize);
        } else {
            c.closed_landed = self.landed_tombstones.len();
        }
        c
    }

    pub fn golden_signals(&self, log_bytes: u64, threshold: u64) -> LedgerGoldenSignals {
        let live_wt_leases = self
            .wt_leases
            .values()
            .filter(|l| l.state != LeaseState::Reaped)
            .count();
        let ratio = if threshold > 0 {
            log_bytes as f64 / threshold as f64
        } else {
            0.0
        };
        let max_overtakes = self
            .queue_state
            .as_ref()
            .and_then(|q| q.active_batch.as_ref())
            .map(|ab| ab.fast_lane_overtakes.min(usize::from(u8::MAX)) as u8)
            .unwrap_or(0)
            .max(self.ledger.max_active_overtakes());
        LedgerGoldenSignals {
            latency: LedgerLatencySignals {
                apply_us: compute_us_dist(&self.sre.apply_us_samples),
                read_us: compute_us_dist(&self.sre.read_us_samples),
                lock_wait_us: compute_us_dist(&self.sre.lock_wait_us_samples),
            },
            traffic: LedgerTrafficSignals {
                seq: self.ledger.seq,
                ops_total: self.sre.ops_total.clone(),
                wt_upserts_total: self.sre.wt_upserts_total,
                wake_writes_total: self.sre.wake_writes_total,
                compactions_total: self.sre.compactions_total,
            },
            errors: LedgerErrorSignals {
                rejects_total: self.sre.rejects_total.clone(),
                torn_tails_repaired: self.sre.torn_tails_repaired,
                crash_cleanups_reconciled: self.sre.crash_cleanups_reconciled,
                main_stale_leases: self.sre.main_stale_leases,
            },
            saturation: LedgerSaturationSignals {
                log_bytes,
                compact_threshold_bytes: threshold,
                log_fill_ratio: ratio,
                live_wt_leases,
                reaped_tombstones: self.reaped_tombstones.len(),
                phase_counts: self.effective_phase_counts(),
                max_active_overtakes: max_overtakes,
            },
        }
    }
}

fn record_lat(sre: &mut LedgerSreCounters, apply_us: u64, lock_wait_us: u64) {
    if apply_us > 0 {
        push_sample(&mut sre.apply_us_samples, apply_us);
    }
    if lock_wait_us > 0 {
        push_sample(&mut sre.lock_wait_us_samples, lock_wait_us);
    }
}

fn apply_sre_event(sre: &mut LedgerSreCounters, kind: &str, detail: Option<String>, value: u64) {
    match kind {
        "reject" => {
            let key = detail.unwrap_or_else(|| "unknown".into());
            *sre.rejects_total.entry(key).or_insert(0) += value.max(1);
        }
        "wake" => sre.wake_writes_total += value.max(1),
        "torn_tail" => sre.torn_tails_repaired += value.max(1),
        "crash_cleanup" => sre.crash_cleanups_reconciled += value.max(1),
        "main_stale_lease" => sre.main_stale_leases += value.max(1),
        "read_us" => push_sample(&mut sre.read_us_samples, value),
        _ => {}
    }
}

/// Encode one CRC-framed record: `[len: u32 LE][crc32: u32 LE][json bytes]`.
pub fn encode_frame(frame: &LedgerFrame) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(frame)?;
    let len = u32::try_from(body.len()).context("ledger frame exceeds 4 GiB")?;
    let checksum = crc32(&body);
    let mut out = Vec::with_capacity(8 + body.len());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&checksum.to_le_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

pub struct ReadFramesOutcome {
    pub frames: Vec<LedgerFrame>,
    pub valid_end_offset: u64,
    pub torn_tail: bool,
}

/// Read all valid CRC-verified frames starting at `start_offset`.
pub fn read_frames_from(path: &Path, start_offset: u64) -> Result<ReadFramesOutcome> {
    let mut file = File::open(path)?;
    let total_len = file.metadata()?.len();
    if start_offset > total_len {
        return Ok(ReadFramesOutcome {
            frames: Vec::new(),
            valid_end_offset: total_len,
            torn_tail: false,
        });
    }
    file.seek(SeekFrom::Start(start_offset))?;
    let mut pos = start_offset;
    let mut frames = Vec::new();
    let mut torn_tail = false;

    while pos < total_len {
        if total_len - pos < 8 {
            torn_tail = true;
            break;
        }
        let mut hdr = [0u8; 8];
        if file.read_exact(&mut hdr).is_err() {
            torn_tail = true;
            break;
        }
        let len = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as u64;
        let expected_crc = u32::from_le_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
        if pos + 8 + len > total_len {
            torn_tail = true;
            break;
        }
        let mut body = vec![0u8; len as usize];
        if file.read_exact(&mut body).is_err() {
            torn_tail = true;
            break;
        }
        if crc32(&body) != expected_crc {
            torn_tail = true;
            break;
        }
        match serde_json::from_slice::<LedgerFrame>(&body) {
            Ok(frame) => {
                frames.push(frame);
                pos += 8 + len;
            }
            Err(e) => {
                // CRC matched, so this is NOT a torn write — fail closed on schema/invariant corruption.
                return Err(anyhow::anyhow!(
                    "corrupt CRC-valid ledger frame at offset {pos}: {e}"
                ));
            }
        }
    }

    Ok(ReadFramesOutcome {
        frames,
        valid_end_offset: pos,
        torn_tail,
    })
}

pub fn truncate_torn_tail(path: &Path, valid_end_offset: u64) -> Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(valid_end_offset)?;
    file.sync_data()?;
    Ok(())
}

pub fn append_frame(path: &Path, frame: &LedgerFrame) -> Result<u64> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let bytes = encode_frame(frame)?;
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(&bytes)?;
    let new_len = file.metadata()?.len();
    Ok(new_len)
}

pub fn write_compacted_snapshot(path: &Path, image: &mut LedgerImage) -> Result<u64> {
    image.compact_in_place();
    let snap = LedgerFrame::Snapshot {
        ledger: image.ledger.clone(),
        wt_leases: image.wt_leases.clone(),
        reaped_tombstones: image.reaped_tombstones.clone(),
        reaped_generation_floor: image.reaped_generation_floor,
        queue_state: image.queue_state.clone().map(Box::new),
        landed_tombstones: image.landed_tombstones.clone(),
        failures: image.failures.clone(),
        claims: image.claims.clone(),
        sre: Box::new(image.sre.clone()),
    };
    let bytes = encode_frame(&snap)?;
    write_atomic(path, &bytes)?;
    Ok(bytes.len() as u64)
}

#[derive(Debug, Clone)]
struct TailCacheEntry {
    file_id: FileIdentity,
    offset: u64,
    image: LedgerImage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    dev: u64,
    ino: u64,
}

fn file_identity(meta: &fs::Metadata) -> FileIdentity {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        FileIdentity {
            dev: meta.dev(),
            ino: meta.ino(),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        FileIdentity { dev: 0, ino: 0 }
    }
}

fn tail_cache() -> &'static Mutex<HashMap<PathBuf, TailCacheEntry>> {
    static CACHE: OnceLock<Mutex<HashMap<PathBuf, TailCacheEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn invalidate_cache(log_path: &Path) {
    if let Ok(mut cache) = tail_cache().lock() {
        cache.remove(log_path);
    }
}

fn read_legacy_leases_dir(paths: &MqPaths) -> Result<BTreeMap<String, WorktreeLease>> {
    let mut map = BTreeMap::new();
    if paths.leases_dir.try_exists()? {
        for entry in fs::read_dir(&paths.leases_dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) == Some("json") {
                if let Ok(raw) = fs::read(&path) {
                    if let Ok(lease) = serde_json::from_slice::<WorktreeLease>(&raw) {
                        map.insert(lease.name.clone(), lease);
                    }
                }
            }
        }
    }
    Ok(map)
}

fn read_legacy_failures_dir(paths: &MqPaths) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let Ok(entries) = fs::read_dir(&paths.failures_dir) else {
        return map;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        if let Ok(raw) = fs::read_to_string(&path) {
            if let Ok(rep) = serde_json::from_str::<FailureReport>(&raw) {
                map.insert(rep.item_id.clone(), raw);
            }
        }
    }
    map
}

fn has_legacy_files(paths: &MqPaths) -> bool {
    paths.state_file.exists() || paths.leases_dir.exists() || paths.failures_dir.exists()
}

/// One-time forced migration under `StateLock`: imports any remaining legacy `state.json`,
/// `leases/*.json`, and `failures/*.json` into `ledger.log`, writes one compacted snapshot,
/// and deletes the legacy files and directories.
pub fn force_migrate_legacy_locked(paths: &MqPaths) -> Result<bool> {
    if !has_legacy_files(paths) {
        return Ok(false);
    }
    let mut img = if paths.ledger_log.try_exists()? {
        load_from_log_uncached(&paths.ledger_log, true)?
    } else {
        LedgerImage::default()
    };

    if img.queue_state.is_none() && paths.state_file.try_exists()? {
        if let Ok(raw) = fs::read(&paths.state_file) {
            if let Ok(qs) = serde_json::from_slice::<QueueState>(&raw) {
                img.queue_state = Some(qs);
            }
        }
    }
    if paths.leases_dir.try_exists()? {
        for (name, lease) in read_legacy_leases_dir(paths)? {
            if !img.wt_leases.contains_key(&name) && !img.reaped_tombstones.contains_key(&name) {
                img.wt_leases.insert(name, lease);
            }
        }
    }
    if paths.failures_dir.try_exists()? {
        for (id, raw) in read_legacy_failures_dir(paths) {
            img.failures.entry(id).or_insert(raw);
        }
    }

    paths.ensure_dirs()?;
    let _ = write_compacted_snapshot(&paths.ledger_log, &mut img)?;
    let _ = fs::remove_file(&paths.state_file);
    let _ = fs::remove_dir_all(&paths.leases_dir);
    let _ = fs::remove_dir_all(&paths.failures_dir);
    invalidate_cache(&paths.ledger_log);
    Ok(true)
}

/// Strictly read-only loader using incremental `(inode, offset)` tail reads.
pub fn load_ledger_image(paths: &MqPaths) -> Result<LedgerImage> {
    let started = Instant::now();
    let log_path = &paths.ledger_log;
    if !log_path.try_exists()? {
        let mut img = LedgerImage::default();
        if paths.state_file.try_exists()? {
            img.queue_state = Some(serde_json::from_slice(&fs::read(&paths.state_file)?)?);
        }
        if paths.leases_dir.try_exists()? {
            img.wt_leases = read_legacy_leases_dir(paths)?;
        }
        if paths.failures_dir.try_exists()? {
            img.failures = read_legacy_failures_dir(paths);
        }
        return Ok(img);
    }

    let meta = fs::metadata(log_path)?;
    let id = file_identity(&meta);
    let len = meta.len();

    let cached_hit = {
        let mut cache = tail_cache().lock().unwrap_or_else(|e| e.into_inner());
        match cache.get_mut(log_path) {
            Some(entry) if entry.file_id == id => {
                if len == entry.offset {
                    let elapsed_us = started.elapsed().as_micros().max(1) as u64;
                    push_sample(&mut entry.image.sre.read_us_samples, elapsed_us);
                    Some(Ok(entry.image.clone()))
                } else if len > entry.offset {
                    Some(Err((entry.offset, entry.image.clone())))
                } else {
                    None
                }
            }
            _ => None,
        }
    };
    if let Some(hit) = cached_hit {
        match hit {
            Ok(img) => return Ok(img),
            Err((prev_offset, mut img)) => {
                let outcome = read_frames_from(log_path, prev_offset)?;
                for f in outcome.frames {
                    img.apply_frame(f);
                }
                if outcome.torn_tail {
                    img.sre.torn_tails_repaired += 1;
                }
                let elapsed_us = started.elapsed().as_micros().max(1) as u64;
                push_sample(&mut img.sre.read_us_samples, elapsed_us);
                let mut cache = tail_cache().lock().unwrap_or_else(|e| e.into_inner());
                cache.insert(
                    log_path.clone(),
                    TailCacheEntry {
                        file_id: id,
                        offset: outcome.valid_end_offset,
                        image: img.clone(),
                    },
                );
                return Ok(img);
            }
        }
    }

    let mut img = load_from_log_uncached(log_path, false)?;
    let elapsed_us = started.elapsed().as_micros().max(1) as u64;
    push_sample(&mut img.sre.read_us_samples, elapsed_us);
    let mut cache = tail_cache().lock().unwrap_or_else(|e| e.into_inner());
    cache.insert(
        log_path.clone(),
        TailCacheEntry {
            file_id: id,
            offset: len,
            image: img.clone(),
        },
    );
    Ok(img)
}

fn load_from_log_uncached(log_path: &Path, repair_torn_tail: bool) -> Result<LedgerImage> {
    let outcome = read_frames_from(log_path, 0)?;
    let mut img = LedgerImage::default();
    for f in outcome.frames {
        img.apply_frame(f);
    }
    if outcome.torn_tail {
        img.sre.torn_tails_repaired += 1;
        if repair_torn_tail {
            truncate_torn_tail(log_path, outcome.valid_end_offset)?;
            let _ = append_frame(
                log_path,
                &LedgerFrame::SreEvent {
                    kind: "torn_tail".into(),
                    detail: None,
                    value: 1,
                },
            );
        }
    }
    Ok(img)
}

fn read_snapshot_frame_bytes(path: &Path) -> u64 {
    let Ok(mut f) = File::open(path) else {
        return 0;
    };
    let mut hdr = [0u8; 4];
    if f.read_exact(&mut hdr).is_err() {
        return 0;
    }
    u64::from(u32::from_le_bytes(hdr)).saturating_add(8)
}

pub fn effective_compact_threshold(path: &Path, base_threshold: u64) -> u64 {
    let snap = read_snapshot_frame_bytes(path);
    base_threshold.max(snap.saturating_mul(2))
}

fn maybe_compact_locked(paths: &MqPaths, new_len: u64, base_threshold: u64, force: bool) -> Result<()> {
    let threshold = effective_compact_threshold(&paths.ledger_log, base_threshold);
    if force || new_len > threshold {
        let mut img = load_from_log_uncached(&paths.ledger_log, true)?;
        let _ = write_compacted_snapshot(&paths.ledger_log, &mut img)?;
        let _ = prune_stale_wakes_locked(paths, &img);
    }
    Ok(())
}

/// Remove stale `.git/mq/wake/<id>` doorbells for non-live items/leases during compaction.
/// Preserves every live item, active worktree lease, and open core ledger lease using the
/// formally verified liveness predicate in `crate::core::wake`. Caller holds `StateLock`.
pub fn prune_stale_wakes_locked(paths: &MqPaths, image: &LedgerImage) -> usize {
    let Ok(entries) = fs::read_dir(&paths.wake_dir) else {
        return 0;
    };
    let live_items: Vec<&str> = image
        .queue_state
        .as_ref()
        .map(|qs| {
            qs.items
                .iter()
                .filter(|it| crate::core::wake::is_item_live(&it.state))
                .map(|it| it.id.as_str())
                .collect()
        })
        .unwrap_or_default();
    let live_wt: Vec<&str> = image
        .wt_leases
        .values()
        .filter(|l| l.state != LeaseState::Reaped)
        .map(|l| l.name.as_str())
        .collect();
    let live_core: Vec<&str> = image
        .ledger
        .leases
        .values()
        .filter(|l| !matches!(l.phase, crate::core::ledger::LeasePhase::Closed { .. }))
        .map(|l| l.id.as_str())
        .collect();
    let keep = crate::core::wake::collect_live_wake_filenames(&live_items, &live_wt, &live_core);

    let mut pruned = 0usize;
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(ToOwned::to_owned) else {
            continue;
        };
        if !keep.contains(&name) && fs::remove_file(entry.path()).is_ok() {
            pruned += 1;
        }
    }
    pruned
}

pub fn reaped_generation_floor(paths: &MqPaths) -> u64 {
    load_ledger_image(paths).map(|img| img.reaped_generation_floor).unwrap_or(0)
}

/// Strictly read-only `QueueState` loader from `ledger.log`.
pub fn load_queue_state(paths: &MqPaths) -> Result<Option<QueueState>> {
    Ok(load_ledger_image(paths)?.hydrated_queue_state())
}

/// Persist a `QueueState` transition via one `O(1)` CRC-framed `QueueDelta` in `ledger.log`
/// and fire per-task `.git/mq/wake/<id>` doorbells. Caller holds `StateLock`.
pub fn save_queue_state_locked(
    paths: &MqPaths,
    _before: Option<&QueueState>,
    after: &QueueState,
    lock_wait_us: u64,
) -> Result<()> {
    let started = Instant::now();
    paths.ensure_dirs()?;
    let migrated = force_migrate_legacy_locked(paths)?;

    let ledger_img = load_ledger_image(paths).ok();
    let needs_tombstone_compact = ledger_img.as_ref().is_some_and(|img| {
        img.reaped_tombstones.len() > MAX_REAPED_TOMBSTONES * 2
            || img.landed_tombstones.len() > MAX_LANDED_TOMBSTONES * 2
            || img.queue_state.as_ref().is_some_and(|q| {
                q.items
                    .iter()
                    .filter(|i| matches!(i.state, ItemState::Landed))
                    .count()
                    > KEEP_RECENT_LANDED_FULL * 2
            })
    });
    let ledger_prev = ledger_img.and_then(|img| img.hydrated_queue_state());
    let (upserted, removed) = compute_queue_delta(ledger_prev.as_ref(), after);
    if !migrated
        && !needs_tombstone_compact
        && upserted.is_empty()
        && removed.is_empty()
        && ledger_prev
            .as_ref()
            .is_some_and(|prev| crate::core::ledger_types::queue_header_unchanged(prev, after))
    {
        return Ok(());
    }
    let wake_ids: Vec<(String, &'static str)> = upserted
        .iter()
        .map(|it| (it.id.clone(), item_phase_label(&it.state)))
        .chain(removed.iter().map(|id| (id.clone(), "removed")))
        .collect();

    let header = QueueHeader::from_state_diff(ledger_prev.as_ref(), after);
    let apply_us = started.elapsed().as_micros().max(1) as u64;
    let frame = LedgerFrame::QueueDelta {
        header: Box::new(header),
        upserted,
        removed,
        apply_us,
        lock_wait_us,
    };
    let new_len = append_frame(&paths.ledger_log, &frame)?;

    for (id, phase) in &wake_ids {
        let _ = write_wake_doorbell(paths, id, after.batch_counter, phase, after.updated_at);
    }

    maybe_compact_locked(paths, new_len, DEFAULT_COMPACT_THRESHOLD_BYTES, needs_tombstone_compact)?;
    invalidate_cache(&paths.ledger_log);
    Ok(())
}

/// Atomically commit a `git mq submit` (queue state + worktree leases + removed failure cards
/// and obsolete claims) in ONE CRC-framed record inside `ledger.log`. Caller holds `StateLock`.
pub fn commit_submit_locked(
    paths: &MqPaths,
    after: &QueueState,
    wt_upserts: Vec<WorktreeLease>,
    remove_failures: Vec<String>,
    remove_claims: Vec<String>,
) -> Result<()> {
    let started = Instant::now();
    paths.ensure_dirs()?;
    let _ = force_migrate_legacy_locked(paths)?;

    let ledger_prev = load_ledger_image(paths)
        .ok()
        .and_then(|img| img.hydrated_queue_state());
    let (upserted, removed) = compute_queue_delta(ledger_prev.as_ref(), after);
    let wake_ids: Vec<(String, &'static str)> = upserted
        .iter()
        .map(|it| (it.id.clone(), item_phase_label(&it.state)))
        .chain(removed.iter().map(|id| (id.clone(), "removed")))
        .collect();
    let wt_wakes: Vec<(String, u64, &'static str, u64)> = wt_upserts
        .iter()
        .map(|l| (l.name.clone(), l.generation, l.state.as_str(), l.updated_at))
        .collect();

    let header = QueueHeader::from_state_diff(ledger_prev.as_ref(), after);
    let apply_us = started.elapsed().as_micros().max(1) as u64;
    let frame = LedgerFrame::SubmitCommit {
        header: Box::new(header),
        upserted,
        removed,
        wt_upserts,
        remove_failures,
        remove_claims,
        apply_us,
    };
    let new_len = append_frame(&paths.ledger_log, &frame)?;

    for (id, phase) in &wake_ids {
        let _ = write_wake_doorbell(paths, id, after.batch_counter, phase, after.updated_at);
    }
    for (name, gen, st, ts) in &wt_wakes {
        let _ = write_wake_doorbell(paths, name, *gen, st, *ts);
    }

    maybe_compact_locked(paths, new_len, DEFAULT_COMPACT_THRESHOLD_BYTES, false)?;
    invalidate_cache(&paths.ledger_log);
    Ok(())
}

/// Persist a `WorktreeLease` update via one `O(1)` CRC append to `ledger.log`.
/// Caller holds `StateLock`.
pub fn upsert_wt_lease_locked(paths: &MqPaths, lease: &WorktreeLease) -> Result<()> {
    upsert_wt_lease_with_threshold(paths, lease, DEFAULT_COMPACT_THRESHOLD_BYTES)
}

pub fn upsert_wt_lease_with_threshold(
    paths: &MqPaths,
    lease: &WorktreeLease,
    compact_threshold: u64,
) -> Result<()> {
    let started = Instant::now();
    paths.ensure_dirs()?;
    let _ = force_migrate_legacy_locked(paths)?;

    let frame = LedgerFrame::WtUpsert {
        lease: Box::new(lease.clone()),
        apply_us: started.elapsed().as_micros().max(1) as u64,
    };
    let new_len = append_frame(&paths.ledger_log, &frame)?;

    let _ = write_wake_doorbell(
        paths,
        &lease.name,
        lease.generation,
        lease.state.as_str(),
        lease.updated_at,
    );

    maybe_compact_locked(paths, new_len, compact_threshold, false)?;
    invalidate_cache(&paths.ledger_log);
    Ok(())
}

/// Persist a `<= 2 KB` failure card inside `ledger.log` (caller holds `StateLock`).
pub fn save_failure_card_locked(paths: &MqPaths, id: &str, json: &str) -> Result<()> {
    paths.ensure_dirs()?;
    let _ = force_migrate_legacy_locked(paths)?;
    let new_len = append_frame(
        &paths.ledger_log,
        &LedgerFrame::FailureUpsert {
            id: id.to_string(),
            json: json.to_string(),
        },
    )?;
    maybe_compact_locked(paths, new_len, DEFAULT_COMPACT_THRESHOLD_BYTES, false)?;
    invalidate_cache(&paths.ledger_log);
    Ok(())
}

/// Remove a failure card from `ledger.log` (caller holds `StateLock`).
pub fn remove_failure_card_locked(paths: &MqPaths, id: &str) -> Result<()> {
    if !paths.ledger_log.try_exists()? {
        let _ = fs::remove_file(paths.failure_path(id));
        return Ok(());
    }
    let new_len = append_frame(
        &paths.ledger_log,
        &LedgerFrame::FailureRemove { id: id.to_string() },
    )?;
    maybe_compact_locked(paths, new_len, DEFAULT_COMPACT_THRESHOLD_BYTES, false)?;
    invalidate_cache(&paths.ledger_log);
    Ok(())
}

pub fn load_failure_card_json(paths: &MqPaths, id: &str) -> Option<String> {
    load_ledger_image(paths)
        .ok()
        .and_then(|img| img.failures.get(id).cloned())
}

pub fn load_all_failures(paths: &MqPaths) -> Result<Vec<FailureReport>> {
    let img = load_ledger_image(paths)?;
    let mut out = Vec::with_capacity(img.failures.len());
    for raw in img.failures.values() {
        if let Ok(rep) = serde_json::from_str::<FailureReport>(raw) {
            out.push(rep);
        }
    }
    out.sort_by_key(|a| std::cmp::Reverse(a.timestamp));
    Ok(out)
}

/// Local-mode atomic claim CAS inside `ledger.log` (0 `git` subprocess forks).
/// Caller holds `StateLock`.
pub fn cas_local_claim_locked(
    paths: &MqPaths,
    item_id: &str,
    owner: &str,
    now: u64,
    ttl_secs: u64,
    is_crashed: &dyn Fn(&ClaimLease) -> bool,
) -> Result<std::result::Result<ClaimLease, ClaimLease>> {
    let started = Instant::now();
    paths.ensure_dirs()?;
    let _ = force_migrate_legacy_locked(paths)?;
    let img = load_ledger_image(paths)?;
    if let Some(cur) = img.claims.get(item_id) {
        if cur.expires_at > now
            && !is_crashed(cur)
            && (cur.owner != owner || owner == "git-mq-fix")
        {
            return Ok(Err(cur.clone()));
        }
    }
    let claim = ClaimLease {
        item_id: item_id.to_string(),
        owner: owner.to_string(),
        claimed_at: now,
        expires_at: now.saturating_add(ttl_secs.max(1)),
        lease_sha: format!("ledger-seq-{}", img.ledger.seq.saturating_add(1)),
    };
    let apply_us = started.elapsed().as_micros().max(1) as u64;
    let new_len = append_frame(
        &paths.ledger_log,
        &LedgerFrame::ClaimUpsert {
            claim: claim.clone(),
            apply_us,
        },
    )?;
    maybe_compact_locked(paths, new_len, DEFAULT_COMPACT_THRESHOLD_BYTES, false)?;
    invalidate_cache(&paths.ledger_log);
    Ok(Ok(claim))
}

pub fn read_local_claim(paths: &MqPaths, item_id: &str) -> Option<ClaimLease> {
    load_ledger_image(paths)
        .ok()
        .and_then(|img| img.claims.get(item_id).cloned())
}

pub fn remove_local_claim_locked(paths: &MqPaths, item_id: &str) -> Result<()> {
    if !paths.ledger_log.try_exists()? {
        return Ok(());
    }
    let new_len = append_frame(
        &paths.ledger_log,
        &LedgerFrame::ClaimRemove {
            id: item_id.to_string(),
        },
    )?;
    maybe_compact_locked(paths, new_len, DEFAULT_COMPACT_THRESHOLD_BYTES, false)?;
    invalidate_cache(&paths.ledger_log);
    Ok(())
}

/// CAS-release a local claim only if its `lease_sha` matches `expected_sha`.
/// Caller holds `StateLock`.
pub fn release_local_claim_if_matching_locked(
    paths: &MqPaths,
    item_id: &str,
    expected_sha: &str,
) -> Result<bool> {
    if !paths.ledger_log.try_exists()? {
        return Ok(false);
    }
    let img = load_ledger_image(paths)?;
    let matches = img
        .claims
        .get(item_id)
        .is_some_and(|c| c.lease_sha == expected_sha);
    if !matches {
        return Ok(false);
    }
    remove_local_claim_locked(paths, item_id)?;
    Ok(true)
}

/// Apply a pure `Ledger` command atomically under caller's `StateLock`.
pub fn apply_ledger_cmd_locked(
    paths: &MqPaths,
    now: u64,
    cmd: Cmd,
    lock_wait_us: u64,
) -> Result<std::result::Result<Delta, Reject>> {
    let started = Instant::now();
    let mut img = if paths.ledger_log.try_exists()? {
        load_from_log_uncached(&paths.ledger_log, true)?
    } else {
        LedgerImage::default()
    };
    match step(&img.ledger, now, cmd) {
        Ok(delta) => {
            let apply_us = started.elapsed().as_micros().max(1) as u64;
            let frame = LedgerFrame::Delta {
                delta: delta.clone(),
                apply_us,
                lock_wait_us,
            };
            let new_len = append_frame(&paths.ledger_log, &frame)?;
            img.apply_frame(frame);
            for updated in &delta.updated {
                let _ = write_wake_doorbell(
                    paths,
                    &updated.id,
                    updated.epoch,
                    updated.phase.as_str(),
                    now,
                );
            }
            maybe_compact_locked(paths, new_len, DEFAULT_COMPACT_THRESHOLD_BYTES, false)?;
            invalidate_cache(&paths.ledger_log);
            Ok(Ok(delta))
        }
        Err(reject) => {
            if paths.ledger_log.try_exists()? {
                let _ = append_frame(
                    &paths.ledger_log,
                    &LedgerFrame::SreEvent {
                        kind: "reject".into(),
                        detail: Some(reject.as_str().into()),
                        value: 1,
                    },
                );
            }
            Ok(Err(reject))
        }
    }
}

pub fn record_main_stale_lease(paths: &MqPaths) {
    if paths.ledger_log.try_exists().unwrap_or(false) {
        let _ = append_frame(
            &paths.ledger_log,
            &LedgerFrame::SreEvent {
                kind: "main_stale_lease".into(),
                detail: None,
                value: 1,
            },
        );
    }
}

pub fn record_crash_cleanup(paths: &MqPaths, detail: &str) {
    if paths.ledger_log.try_exists().unwrap_or(false) {
        let _ = append_frame(
            &paths.ledger_log,
            &LedgerFrame::SreEvent {
                kind: "crash_cleanup".into(),
                detail: Some(detail.to_string()),
                value: 1,
            },
        );
    }
}

/// Ring an ~80-byte per-task wake doorbell at `.git/mq/wake/<id>` via in-place write.
/// Keeps the watched inode stable so `kqueue` receives `NOTE_WRITE` without fd churn.
pub fn write_wake_doorbell(
    paths: &MqPaths,
    id: &str,
    epoch: u64,
    phase: &str,
    updated_at: u64,
) -> Result<()> {
    fs::create_dir_all(&paths.wake_dir)?;
    let bytes = serde_json::to_vec(&serde_json::json!({
        "id": id,
        "epoch": epoch,
        "phase": phase,
        "updated_at": updated_at,
    }))?;
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(paths.wake_path(id))?;
    file.write_all(&bytes)?;
    Ok(())
}

/// Atomically create an empty `.git/mq/wake/<id>` doorbell only if missing (`O_CREAT | O_EXCL`).
pub fn ensure_wake_bell_if_missing(paths: &MqPaths, id: &str) -> Result<()> {
    fs::create_dir_all(&paths.wake_dir)?;
    match OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(paths.wake_path(id))
    {
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e.into()),
    }
}

pub fn ledger_golden_signals(paths: &MqPaths) -> Result<LedgerGoldenSignals> {
    let img = load_ledger_image(paths)?;
    let log_bytes = fs::metadata(&paths.ledger_log).map(|m| m.len()).unwrap_or(0);
    let threshold = effective_compact_threshold(&paths.ledger_log, DEFAULT_COMPACT_THRESHOLD_BYTES);
    Ok(img.golden_signals(log_bytes, threshold))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::ledger::CmdKind;

    #[test]
    fn inline_crc32_matches_ieee_standard_check_vector() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0x0000_0000);
    }

    #[test]
    fn byte_level_torn_write_nemesis_recovers_atomically_at_every_offset() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = MqPaths::from_common_dir(tmp.path());
        paths.ensure_dirs().unwrap();

        let r1 = apply_ledger_cmd_locked(
            &paths,
            1,
            Cmd {
                id: "feat-a".into(),
                expected: 0,
                kind: CmdKind::Create {
                    deps: vec![],
                    owner: "alice".into(),
                    deadline: 100,
                },
            },
            10,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r1.seq, 1);

        let good_bytes = fs::read(&paths.ledger_log).unwrap();
        let img_before = load_from_log_uncached(&paths.ledger_log, false).unwrap();
        let d2 = step(
            &img_before.ledger,
            2,
            Cmd {
                id: "feat-a".into(),
                expected: 1,
                kind: CmdKind::Submit { sha: "abc123".into() },
            },
        )
        .unwrap();
        let second_frame = encode_frame(&LedgerFrame::Delta {
            delta: d2,
            apply_us: 15,
            lock_wait_us: 2,
        })
        .unwrap();

        for cut in 1..second_frame.len() {
            let mut torn = good_bytes.clone();
            torn.extend_from_slice(&second_frame[..cut]);
            fs::write(&paths.ledger_log, &torn).unwrap();

            let repaired = load_from_log_uncached(&paths.ledger_log, true).unwrap();
            assert_eq!(repaired.ledger.seq, 1, "torn tail at cut={cut} must not apply");
            assert_eq!(repaired.sre.torn_tails_repaired, 1);
            assert_eq!(
                repaired.ledger.get("feat-a").unwrap().phase.as_str(),
                "working"
            );
            let ok = apply_ledger_cmd_locked(
                &paths,
                3,
                Cmd {
                    id: "feat-a".into(),
                    expected: 1,
                    kind: CmdKind::Submit { sha: "def456".into() },
                },
                5,
            )
            .unwrap()
            .unwrap();
            assert_eq!(ok.seq, 2);
            fs::write(&paths.ledger_log, &good_bytes).unwrap();
        }
    }

    #[test]
    fn forced_legacy_migration_imports_and_deletes_legacy_files() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = MqPaths::from_common_dir(tmp.path());
        paths.ensure_dirs().unwrap();
        fs::create_dir_all(&paths.leases_dir).unwrap();
        fs::create_dir_all(&paths.failures_dir).unwrap();

        let qs = QueueState {
            repo_name: "demo".into(),
            target_branch: "main".into(),
            target_sha: "abc".into(),
            effective_batch_size: 4,
            ..Default::default()
        };
        fs::write(&paths.state_file, serde_json::to_vec(&qs).unwrap()).unwrap();
        assert!(force_migrate_legacy_locked(&paths).unwrap());
        assert!(paths.ledger_log.exists());
        assert!(!paths.state_file.exists());
        assert!(!paths.leases_dir.exists());
        assert!(!paths.failures_dir.exists());
        assert_eq!(load_queue_state(&paths).unwrap().unwrap().target_sha, "abc");
    }

    #[test]
    fn landed_compaction_preserves_exact_stats_and_no_legacy_files_written() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = MqPaths::from_common_dir(tmp.path());
        paths.ensure_dirs().unwrap();

        let mut qs = QueueState {
            repo_name: "demo".into(),
            target_branch: "main".into(),
            target_sha: "abc".into(),
            batch_counter: 120,
            effective_batch_size: 4,
            ..Default::default()
        };
        for i in 0..150u64 {
            qs.items.push(QueueItem {
                id: format!("landed-{i:03}"),
                slug: format!("slug-{i:03}"),
                sha: format!("sha-{i:03}"),
                branch: format!("wt/slug-{i:03}"),
                ref_name: format!("refs/mq/queue/landed-{i:03}"),
                priority: crate::core::state::Priority::Normal,
                after: Vec::new(),
                submitted_at: 1_000 + i * 30,
                state: ItemState::Landed,
                landed_sha: Some(format!("land-{i:03}")),
                finished_at: Some(1_010 + i * 30),
                verify_secs: Some(5.0 + (i % 7) as f64),
                failure_summary: None,
                repro_cmd: Some("cargo test".into()),
                submitted_by: Some("alice".into()),
                session: None,
                base_sha: None,
                lease_id: Some(format!("wt-{i:03}")),
                group: Some("g1".into()),
                origin_session: None,
                lease_generation: Some(1),
                dispatch_until: None,
                task_id: None,
                title: Some(format!("Commit {i}")),
                impact: None,
                owner: Some("alice".into()),
                owner_expires_at: None,
                owner_transfers: 0,
                replaced_by: None,
                author_family: None,
                author_model: None,
                traceparent: None,
            });
        }
        let expected_stats = qs.compute_stats();
        save_queue_state_locked(&paths, None, &qs, 5).unwrap();
        // Force one compaction cycle via second write.
        let mut qs2 = qs.clone();
        qs2.batch_counter = 121;
        save_queue_state_locked(&paths, Some(&qs), &qs2, 4).unwrap();

        assert!(!paths.state_file.exists(), "must not write legacy state.json");
        assert!(!paths.leases_dir.exists(), "must not create legacy leases/");
        let img = load_ledger_image(&paths).unwrap();
        assert_eq!(img.landed_tombstones.len(), 150 - 64);
        assert_eq!(img.queue_state.as_ref().unwrap().items.len(), 64);
        assert_eq!(
            load_queue_state(&paths).unwrap().unwrap().compute_stats().landed,
            expected_stats.landed
        );
    }
}
