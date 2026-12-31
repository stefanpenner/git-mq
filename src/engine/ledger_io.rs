//! Single-file CRC-framed append-only `ledger.log` store, incremental tail reader,
//! per-task `wake/<id>` doorbells, and the 4 Google SRE Golden Signals for `Ledger`.
//!
//! Frame layout (zero external crates):
//!   `[len: u32 LE][crc32: u32 LE][utf-8 json bytes]`

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Instant, SystemTime};

use crate::core::ledger::{step, Cmd, Delta, Ledger, PhaseCounts, Reject};
pub use crate::core::ledger_types::{
    crc32, LedgerErrorSignals, LedgerGoldenSignals, LedgerLatencySignals, LedgerSaturationSignals,
    LedgerSreCounters, LedgerTrafficSignals, QueueHeader, UsLatencyDist,
};
use crate::core::ledger_types::{
    apply_queue_delta, build_compact_state_compat, compact_queue_state_landed, compute_queue_delta,
    compute_us_dist, hydrate_queue_state, item_phase_label, merge_external_state_file, push_sample,
    LandedTombstone, KEEP_RECENT_LANDED_FULL,
};
use crate::core::state::{ItemState, QueueItem, QueueState};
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        queue_state: Option<Box<QueueState>>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        landed_tombstones: Vec<LandedTombstone>,
        #[serde(default)]
        last_compat_state_crc: u32,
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
        compat_state_crc: u32,
        #[serde(default)]
        apply_us: u64,
        #[serde(default)]
        lock_wait_us: u64,
    },
    WtUpsert {
        lease: Box<WorktreeLease>,
        #[serde(default)]
        apply_us: u64,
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
    pub queue_state: Option<QueueState>,
    pub landed_tombstones: Vec<LandedTombstone>,
    pub last_compat_state_crc: u32,
    pub sre: LedgerSreCounters,
}

impl LedgerImage {
    pub fn apply_frame(&mut self, frame: LedgerFrame) {
        match frame {
            LedgerFrame::Snapshot {
                ledger,
                wt_leases,
                reaped_tombstones,
                queue_state,
                landed_tombstones,
                last_compat_state_crc,
                sre,
            } => {
                self.ledger = ledger;
                self.wt_leases = wt_leases;
                self.reaped_tombstones = reaped_tombstones;
                self.queue_state = queue_state.map(|q| *q);
                self.landed_tombstones = landed_tombstones;
                self.last_compat_state_crc = last_compat_state_crc;
                self.sre = *sre;
            }
            LedgerFrame::Delta {
                delta,
                apply_us,
                lock_wait_us,
            } => {
                *self.sre.ops_total.entry(delta.op.clone()).or_insert(0) += 1;
                if apply_us > 0 {
                    push_sample(&mut self.sre.apply_us_samples, apply_us);
                }
                if lock_wait_us > 0 {
                    push_sample(&mut self.sre.lock_wait_us_samples, lock_wait_us);
                }
                self.ledger.apply(&delta);
            }
            LedgerFrame::QueueDelta {
                header,
                upserted,
                removed,
                compat_state_crc,
                apply_us,
                lock_wait_us,
            } => {
                let qs = self.queue_state.get_or_insert_with(QueueState::default);
                apply_queue_delta(qs, &header, upserted, &removed);
                if compat_state_crc != 0 {
                    self.last_compat_state_crc = compat_state_crc;
                }
                *self.sre.ops_total.entry("queue_delta".into()).or_insert(0) += 1;
                if apply_us > 0 {
                    push_sample(&mut self.sre.apply_us_samples, apply_us);
                }
                if lock_wait_us > 0 {
                    push_sample(&mut self.sre.lock_wait_us_samples, lock_wait_us);
                }
            }
            LedgerFrame::WtUpsert { lease, apply_us } => {
                let lease = *lease;
                self.reaped_tombstones.remove(&lease.name);
                self.wt_leases.insert(lease.name.clone(), lease);
                self.sre.wt_upserts_total += 1;
                if apply_us > 0 {
                    push_sample(&mut self.sre.apply_us_samples, apply_us);
                }
            }
            LedgerFrame::SreEvent {
                kind,
                detail,
                value,
            } => match kind.as_str() {
                "reject" => {
                    let key = detail.unwrap_or_else(|| "unknown".into());
                    *self.sre.rejects_total.entry(key).or_insert(0) += value.max(1);
                }
                "wake" => self.sre.wake_writes_total += value.max(1),
                "torn_tail" => self.sre.torn_tails_repaired += value.max(1),
                "crash_cleanup" => self.sre.crash_cleanups_reconciled += value.max(1),
                "main_stale_lease" => self.sre.main_stale_leases += value.max(1),
                "read_us" => push_sample(&mut self.sre.read_us_samples, value),
                _ => {}
            },
        }
    }

    /// Compact old unreferenced `Reaped` leases into lightweight tombstones while keeping
    /// every live lease, every lease referenced by a live dependent, and recent reaped leases.
    pub fn compact_in_place(&mut self) {
        let mut referenced: HashSet<String> = HashSet::new();
        for l in self.wt_leases.values() {
            if l.state != LeaseState::Reaped {
                for dep in &l.deps {
                    referenced.insert(dep.clone());
                }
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

    /// Materialize the full sorted list of `WorktreeLease` entries (live + tombstones).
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
        c.closed_landed += self.landed_tombstones.len();
        if let Some(ref qs) = self.queue_state {
            for it in &qs.items {
                match &it.state {
                    ItemState::Queued => c.queued += 1,
                    ItemState::Testing => c.testing += 1,
                    ItemState::Landed => c.closed_landed += 1,
                    ItemState::Quarantined(r) if r.is_cancellation() => c.closed_cancelled += 1,
                    ItemState::Quarantined(_) => c.failed += 1,
                }
            }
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

/// Outcome of reading frames starting at `start_offset`.
pub struct ReadFramesOutcome {
    pub frames: Vec<LedgerFrame>,
    pub valid_end_offset: u64,
    pub torn_tail: bool,
}

/// Read all valid CRC-verified frames starting at `start_offset`.
/// Stops cleanly at the first incomplete or CRC-mismatched tail frame.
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
            Err(_) => {
                torn_tail = true;
                break;
            }
        }
    }

    Ok(ReadFramesOutcome {
        frames,
        valid_end_offset: pos,
        torn_tail,
    })
}

/// Truncate a torn tail frame at `valid_end_offset` (caller holds `StateLock`).
pub fn truncate_torn_tail(path: &Path, valid_end_offset: u64) -> Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(valid_end_offset)?;
    file.sync_data()?;
    Ok(())
}

/// Append one CRC-framed record to `ledger.log`.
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

/// Atomically compact `image` into a single Snapshot frame via temp-file + rename.
pub fn write_compacted_snapshot(path: &Path, image: &mut LedgerImage) -> Result<u64> {
    image.compact_in_place();
    let snap = LedgerFrame::Snapshot {
        ledger: image.ledger.clone(),
        wt_leases: image.wt_leases.clone(),
        reaped_tombstones: image.reaped_tombstones.clone(),
        queue_state: image.queue_state.clone().map(Box::new),
        landed_tombstones: image.landed_tombstones.clone(),
        last_compat_state_crc: image.last_compat_state_crc,
        sre: Box::new(image.sre.clone()),
    };
    let bytes = encode_frame(&snap)?;
    write_atomic(path, &bytes)?;
    Ok(bytes.len() as u64)
}

fn state_file_newer_than_ledger(paths: &MqPaths, ledger_mtime: Option<SystemTime>) -> bool {
    let Some(lm) = ledger_mtime else {
        return paths.state_file.exists();
    };
    fs::metadata(&paths.state_file)
        .ok()
        .and_then(|m| m.modified().ok())
        .is_some_and(|sm| sm >= lm)
}

/// Load authoritative `QueueState` from `ledger.log` (strictly read-only — never compacts
/// without `StateLock`). If an external tool/test edited `state.json` directly (CRC differs
/// from our own last compat write), returns the merged external `QueueState`.
pub fn load_queue_state(paths: &MqPaths) -> Result<Option<QueueState>> {
    let log_exists = paths.ledger_log.try_exists()?;
    let state_exists = paths.state_file.try_exists()?;
    if !log_exists && !state_exists {
        return Ok(None);
    }

    if !log_exists {
        let ext: QueueState = serde_json::from_slice(&fs::read(&paths.state_file)?)?;
        return Ok(Some(ext));
    }

    let img = load_ledger_image(paths)?;

    if state_exists {
        let raw = fs::read(&paths.state_file)?;
        let raw_crc = crc32(&raw);
        let extern_edit = if img.last_compat_state_crc != 0 {
            raw_crc != img.last_compat_state_crc
        } else {
            let ledger_mtime = fs::metadata(&paths.ledger_log)
                .ok()
                .and_then(|m| m.modified().ok());
            state_file_newer_than_ledger(paths, ledger_mtime)
        };
        if extern_edit {
            let ext: QueueState = serde_json::from_slice(&raw)?;
            return Ok(Some(merge_external_state_file(img.hydrated_queue_state(), ext)));
        }
    }

    if let Some(qs) = img.hydrated_queue_state() {
        return Ok(Some(qs));
    }
    if state_exists {
        let ext: QueueState = serde_json::from_slice(&fs::read(&paths.state_file)?)?;
        return Ok(Some(ext));
    }
    Ok(None)
}

/// Persist a `QueueState` transition as an `O(1)` CRC-framed `QueueDelta` in `ledger.log`,
/// fire per-task `.git/mq/wake/<id>` doorbells, and write a compact compatibility `state.json`.
/// Caller holds `StateLock`.
pub fn save_queue_state_locked(
    paths: &MqPaths,
    before: Option<&QueueState>,
    after: &QueueState,
    lock_wait_us: u64,
) -> Result<()> {
    let started = Instant::now();
    paths.ensure_dirs()?;

    // Bootstrap ledger.log once under StateLock if migrating from legacy files.
    if !paths.ledger_log.try_exists()? {
        let wt_leases = read_legacy_leases_dir(paths).unwrap_or_default();
        let mut boot = LedgerImage {
            wt_leases,
            queue_state: Some(after.clone()),
            ..Default::default()
        };
        let compat = build_compact_state_compat(after);
        let compat_bytes = serde_json::to_vec(&compat)?;
        boot.last_compat_state_crc = crc32(&compat_bytes);
        write_atomic(&paths.state_file, &compat_bytes)?;
        let _ = write_compacted_snapshot(&paths.ledger_log, &mut boot)?;
        if let Ok(mut cache) = tail_cache().lock() {
            cache.remove(&paths.ledger_log);
        }
        return Ok(());
    }

    let _ = before;
    // Always diff against ledger.log's own persisted QueueState (via O(1) tail cache)
    // so external edits loaded from state.json are persisted even when `before == after`.
    let ledger_img = load_ledger_image(paths).ok();
    let full_landed_in_qs = ledger_img
        .as_ref()
        .and_then(|img| img.queue_state.as_ref())
        .map(|q| {
            q.items
                .iter()
                .filter(|i| matches!(i.state, ItemState::Landed))
                .count()
        })
        .unwrap_or(0);
    let ledger_prev = ledger_img.and_then(|img| img.hydrated_queue_state());
    let (upserted, removed) = compute_queue_delta(ledger_prev.as_ref(), after);
    let wake_ids: Vec<(String, &'static str)> = upserted
        .iter()
        .map(|it| (it.id.clone(), item_phase_label(&it.state)))
        .collect();

    // Write compat state.json BEFORE appending to ledger.log so ledger.log mtime >= state.json
    // and stamp its CRC inside QueueDelta so readers never confuse our own write with external edits.
    let compat = build_compact_state_compat(after);
    let compat_bytes = serde_json::to_vec(&compat)?;
    let compat_crc = crc32(&compat_bytes);
    write_atomic(&paths.state_file, &compat_bytes)?;

    let header = QueueHeader::from_state_diff(ledger_prev.as_ref(), after);
    let apply_us = started.elapsed().as_micros().max(1) as u64;
    let frame = LedgerFrame::QueueDelta {
        header: Box::new(header),
        upserted,
        removed,
        compat_state_crc: compat_crc,
        apply_us,
        lock_wait_us,
    };
    let new_len = append_frame(&paths.ledger_log, &frame)?;

    for (id, phase) in &wake_ids {
        let _ = write_wake_doorbell(paths, id, after.batch_counter, phase, after.updated_at);
    }

    let threshold = effective_compact_threshold(&paths.ledger_log, DEFAULT_COMPACT_THRESHOLD_BYTES);
    if new_len > threshold || full_landed_in_qs > KEEP_RECENT_LANDED_FULL * 2 {
        let mut img = load_from_log_uncached(&paths.ledger_log, true)?;
        let _ = write_compacted_snapshot(&paths.ledger_log, &mut img)?;
    }

    if let Ok(mut cache) = tail_cache().lock() {
        cache.remove(&paths.ledger_log);
    }
    Ok(())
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
    mtime: Option<SystemTime>,
}

fn file_identity(meta: &fs::Metadata) -> FileIdentity {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        FileIdentity {
            dev: meta.dev(),
            ino: meta.ino(),
            mtime: meta.modified().ok(),
        }
    }
    #[cfg(not(unix))]
    {
        FileIdentity {
            dev: 0,
            ino: 0,
            mtime: meta.modified().ok(),
        }
    }
}

fn tail_cache() -> &'static Mutex<HashMap<PathBuf, TailCacheEntry>> {
    static CACHE: OnceLock<Mutex<HashMap<PathBuf, TailCacheEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn read_legacy_leases_dir(paths: &MqPaths) -> Result<BTreeMap<String, WorktreeLease>> {
    let mut map = BTreeMap::new();
    if paths.leases_dir.try_exists()? {
        for entry in fs::read_dir(&paths.leases_dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) == Some("json") {
                let lease: WorktreeLease = serde_json::from_slice(&fs::read(&path)?)?;
                crate::engine::wt::lease::validate_lease_name(&lease.name)?;
                if paths.lease_path(&lease.name) != path {
                    anyhow::bail!("lease name mismatch at {}", path.display());
                }
                map.insert(lease.name.clone(), lease);
            }
        }
    }
    Ok(map)
}

fn legacy_dir_newer_than_ledger(paths: &MqPaths, ledger_mtime: Option<SystemTime>) -> bool {
    let Some(lm) = ledger_mtime else {
        return true;
    };
    let Ok(dir_meta) = fs::metadata(&paths.leases_dir) else {
        return false;
    };
    if dir_meta.modified().ok().is_some_and(|dm| dm > lm) {
        return true;
    }
    // Also check recently modified active lease files only if leases_dir is small (e.g. unit tests
    // that overwrite `leases/<name>.json` in place without changing directory mtime).
    if let Ok(entries) = fs::read_dir(&paths.leases_dir) {
        let mut count = 0usize;
        for entry in entries.flatten() {
            count += 1;
            if count > 64 {
                // Large production repos like starlift (2,900+ files): directory mtime check suffices.
                return false;
            }
            if entry
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .is_some_and(|fm| fm > lm)
            {
                return true;
            }
        }
    }
    false
}

/// Load the current `LedgerImage` using incremental `(inode, offset)` tail reads.
/// Auto-bootstraps `ledger.log` from existing `leases/*.json` on first open.
pub fn load_ledger_image(paths: &MqPaths) -> Result<LedgerImage> {
    let started = Instant::now();
    let log_path = &paths.ledger_log;
    let log_exists = log_path.try_exists()?;

    if !log_exists {
        if !paths.leases_dir.try_exists()? {
            return Ok(LedgerImage::default());
        }
        let legacy = read_legacy_leases_dir(paths)?;
        let mut img = LedgerImage {
            wt_leases: legacy,
            ..Default::default()
        };
        let elapsed_us = started.elapsed().as_micros() as u64;
        push_sample(&mut img.sre.read_us_samples, elapsed_us.max(1));
        return Ok(img);
    }

    let meta = fs::metadata(log_path)?;
    let id = file_identity(&meta);

    // Strictly read-only: if an external tool/test edited `leases/*.json` after `ledger.log`,
    // merge in memory without mutating `ledger.log` outside `StateLock`.
    if legacy_dir_newer_than_ledger(paths, id.mtime) {
        let mut img = load_from_log_uncached(log_path, false)?;
        let legacy = read_legacy_leases_dir(paths)?;
        for (name, lease) in legacy {
            img.reaped_tombstones.remove(&name);
            img.wt_leases.insert(name, lease);
        }
        return Ok(img);
    }

    let len = meta.len();
    let cached_hit = {
        let mut cache = tail_cache().lock().unwrap_or_else(|e| e.into_inner());
        match cache.get_mut(log_path) {
            Some(entry) if entry.file_id.dev == id.dev && entry.file_id.ino == id.ino => {
                if len == entry.offset {
                    let elapsed_us = started.elapsed().as_micros() as u64;
                    push_sample(&mut entry.image.sre.read_us_samples, elapsed_us.max(1));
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
                let elapsed_us = started.elapsed().as_micros() as u64;
                push_sample(&mut img.sre.read_us_samples, elapsed_us.max(1));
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
    let elapsed_us = started.elapsed().as_micros() as u64;
    push_sample(&mut img.sre.read_us_samples, elapsed_us.max(1));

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

/// Persist a `WorktreeLease` update via one `O(1)` CRC append to `ledger.log`
/// plus a per-task wake doorbell at `.git/mq/wake/<name>`.
/// Caller holds `StateLock`.
pub fn upsert_wt_lease_locked(paths: &MqPaths, lease: &WorktreeLease) -> Result<()> {
    upsert_wt_lease_with_threshold(paths, lease, DEFAULT_COMPACT_THRESHOLD_BYTES)
}

/// Read the byte length of the first frame (the compacted snapshot) in O(1) (4 bytes).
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

/// Effective compaction threshold: `max(base, 2 * snapshot_bytes)` so large repos never thrash.
pub fn effective_compact_threshold(path: &Path, base_threshold: u64) -> u64 {
    let snap = read_snapshot_frame_bytes(path);
    base_threshold.max(snap.saturating_mul(2))
}

pub fn upsert_wt_lease_with_threshold(
    paths: &MqPaths,
    lease: &WorktreeLease,
    compact_threshold: u64,
) -> Result<()> {
    let started = Instant::now();
    // Keep live non-reaped compatibility JSON file BEFORE writing ledger.log so ledger.log
    // mtime >= leases_dir mtime (eliminates spurious resyncs and extra compactions).
    if lease.state == LeaseState::Reaped {
        let _ = fs::remove_file(paths.lease_path(&lease.name));
    } else if paths.leases_dir.try_exists()? || lease.state != LeaseState::Reaped {
        fs::create_dir_all(&paths.leases_dir)?;
        let bytes = serde_json::to_vec_pretty(lease)?;
        write_atomic(&paths.lease_path(&lease.name), &bytes)?;
    }

    // Bootstrap ledger.log once under StateLock if migrating from legacy files.
    if !paths.ledger_log.try_exists()? {
        let mut wt_leases = read_legacy_leases_dir(paths).unwrap_or_default();
        wt_leases.insert(lease.name.clone(), lease.clone());
        let queue_state = paths
            .state_file
            .try_exists()
            .unwrap_or(false)
            .then(|| fs::read(&paths.state_file).ok())
            .flatten()
            .and_then(|b| serde_json::from_slice::<QueueState>(&b).ok());
        let mut boot = LedgerImage {
            wt_leases,
            queue_state,
            ..Default::default()
        };
        boot.sre.wt_upserts_total = 1;
        boot.sre.wake_writes_total = 1;
        let _ = write_compacted_snapshot(&paths.ledger_log, &mut boot)?;
        let _ = write_wake_doorbell(
            paths,
            &lease.name,
            lease.generation,
            lease.state.as_str(),
            lease.updated_at,
        );
        if let Ok(mut cache) = tail_cache().lock() {
            cache.remove(&paths.ledger_log);
        }
        return Ok(());
    }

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

    let threshold = effective_compact_threshold(&paths.ledger_log, compact_threshold);
    if new_len > threshold {
        let mut img = load_from_log_uncached(&paths.ledger_log, true)?;
        let _ = write_compacted_snapshot(&paths.ledger_log, &mut img)?;
    }

    if let Ok(mut cache) = tail_cache().lock() {
        cache.remove(&paths.ledger_log);
    }
    Ok(())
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
            let threshold =
                effective_compact_threshold(&paths.ledger_log, DEFAULT_COMPACT_THRESHOLD_BYTES);
            if new_len > threshold {
                let _ = write_compacted_snapshot(&paths.ledger_log, &mut img)?;
            }
            if let Ok(mut cache) = tail_cache().lock() {
                cache.remove(&paths.ledger_log);
            }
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

/// Record a `main` Git CAS stale-lease event in `ledger.log` SRE counters.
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

/// Record a reconciled crash cleanup (e.g., orphaned worktree or stale lane recovery).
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

/// Write a ~150-byte per-task wake doorbell at `.git/mq/wake/<id>` via atomic rename.
/// Never a source of truth; wakes only watchers of `<id>` with zero false wakeups.
pub fn write_wake_doorbell(
    paths: &MqPaths,
    id: &str,
    epoch: u64,
    phase: &str,
    updated_at: u64,
) -> Result<()> {
    fs::create_dir_all(&paths.wake_dir)?;
    let payload = serde_json::json!({
        "id": id,
        "epoch": epoch,
        "phase": phase,
        "updated_at": updated_at,
    });
    let bytes = serde_json::to_vec(&payload)?;
    write_atomic(&paths.wake_path(id), &bytes)
}

/// Compute the 4 Google SRE Golden Signals for `Ledger` from `ledger.log`.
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

        // Commit a valid Create command first.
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

        // Encode a second frame (Submit) and simulate a crash at EVERY single byte offset.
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
            // File was truncated cleanly and a follow-up Submit now succeeds.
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
            let after = load_from_log_uncached(&paths.ledger_log, false).unwrap();
            assert_eq!(after.ledger.get("feat-a").unwrap().phase.as_str(), "queued");

            // Restore baseline for next cut offset.
            fs::write(&paths.ledger_log, &good_bytes).unwrap();
        }
    }

    #[test]
    fn incremental_tail_reader_and_compaction_preserve_all_leases_and_sre_signals() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = MqPaths::from_common_dir(tmp.path());
        paths.ensure_dirs().unwrap();

        for i in 0..10 {
            let state = if i < 7 {
                LeaseState::Reaped
            } else {
                LeaseState::Active
            };
            let lease = WorktreeLease {
                name: format!("wt-{i}"),
                path: format!("/tmp/wt-{i}"),
                branch: format!("wt/wt-{i}"),
                state,
                landed: i < 7,
                archived: false,
                from: Vec::new(),
                deps: Vec::new(),
                locks: Vec::new(),
                owner: (i >= 7).then(|| "alice".into()),
                session: None,
                origin_session: None,
                pid: None,
                pid_start: None,
                generation: 2,
                created_at: 100 + i as u64,
                updated_at: 100 + i as u64,
                expires_at: 2000,
                submitted_item_id: None,
                submitted_sha: None,
                failure_id: None,
                archive_ref: None,
                slot: None,
                alias_path: None,
                meta: Default::default(),
            };
            // Tiny compaction threshold forces multiple atomic compactions.
            upsert_wt_lease_with_threshold(&paths, &lease, 1024).unwrap();
        }

        let img = load_ledger_image(&paths).unwrap();
        assert_eq!(img.all_wt_leases().len(), 10);
        // Second call hits the (inode, offset) incremental cache cleanly.
        let img2 = load_ledger_image(&paths).unwrap();
        assert_eq!(img2.all_wt_leases().len(), 10);

        let sig = ledger_golden_signals(&paths).unwrap();
        assert_eq!(sig.traffic.wt_upserts_total, 10);
        assert!(sig.traffic.compactions_total >= 1);
        assert_eq!(sig.saturation.live_wt_leases, 3);
        assert_eq!(sig.errors.torn_tails_repaired, 0);
        // Doorbell file exists for per-task watch.
        assert!(paths.wake_path("wt-9").is_file());
    }

    #[test]
    fn queue_delta_preserves_full_landed_history_while_shrinking_compat_state_json() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = MqPaths::from_common_dir(tmp.path());
        paths.ensure_dirs().unwrap();

        let mk_item = |id: &str, state: ItemState| QueueItem {
            id: id.into(),
            slug: id.into(),
            sha: format!("sha-{id}"),
            branch: format!("wt/{id}"),
            ref_name: format!("refs/mq/queue/{id}"),
            priority: crate::core::state::Priority::Normal,
            after: Vec::new(),
            repro_cmd: None,
            session: None,
            replaced_by: None,
            submitted_by: Some("alice".into()),
            owner: Some("alice".into()),
            owner_expires_at: None,
            owner_transfers: 0,
            dispatch_until: None,
            task_id: None,
            group: None,
            origin_session: None,
            lease_id: None,
            lease_generation: None,
            base_sha: None,
            title: None,
            state,
            submitted_at: 100,
            finished_at: Some(120),
            verify_secs: Some(1.0),
            failure_summary: None,
            landed_sha: None,
            impact: None,
            traceparent: None,
        };

        let mut qs = QueueState {
            repo_name: "demo".into(),
            target_branch: "main".into(),
            target_sha: "abc".into(),
            effective_batch_size: 4,
            ..Default::default()
        };
        for i in 0..50 {
            qs.items.push(mk_item(&format!("landed-{i:03}"), ItemState::Landed));
        }
        qs.items.push(mk_item("queued-1", ItemState::Queued));
        save_queue_state_locked(&paths, None, &qs, 42).unwrap();

        // Append an O(1) QueueDelta adding one more item.
        let before = qs.clone();
        qs.items.push(mk_item("testing-1", ItemState::Testing));
        qs.batch_counter = 1;
        save_queue_state_locked(&paths, Some(&before), &qs, 18).unwrap();

        // Authoritative ledger.log retains ALL 52 items.
        let loaded = load_queue_state(&paths).unwrap().unwrap();
        assert_eq!(loaded.items.len(), 52);

        // Compatibility state.json keeps active + recent 32 landed (34 items total).
        let compat: QueueState =
            serde_json::from_slice(&fs::read(&paths.state_file).unwrap()).unwrap();
        assert_eq!(compat.items.len(), 34);

        // SRE signals record queue_delta ops, lock_wait_us, and live phase_counts.
        let sig = ledger_golden_signals(&paths).unwrap();
        assert_eq!(sig.traffic.ops_total.get("queue_delta"), Some(&1));
        assert!(sig.latency.lock_wait_us.count >= 1);
        assert_eq!(sig.saturation.phase_counts.closed_landed, 50);
        assert_eq!(sig.saturation.phase_counts.queued, 1);
        assert_eq!(sig.saturation.phase_counts.testing, 1);
        assert!(paths.wake_path("testing-1").is_file());

        // Repeated reads and writes must NOT thrash compaction (compactions_total stays at 1).
        for step_i in 0..10 {
            let prev = qs.clone();
            qs.batch_counter = 2 + step_i;
            save_queue_state_locked(&paths, Some(&prev), &qs, 10).unwrap();
            let _ = load_queue_state(&paths).unwrap().unwrap();
        }
        let sig2 = ledger_golden_signals(&paths).unwrap();
        assert_eq!(sig2.traffic.compactions_total, 1, "must not thrash compaction on steady writes");
    }

    #[test]
    fn landed_compaction_preserves_exact_stats_and_shrinks_snapshot() {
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
                repro_cmd: Some("cargo test --workspace --all-targets".into()),
                submitted_by: Some("alice".into()),
                session: Some("sess-1".into()),
                base_sha: Some("base000".into()),
                lease_id: Some(format!("wt-{i:03}")),
                group: Some("g1".into()),
                origin_session: Some("sess-1".into()),
                lease_generation: Some(1),
                dispatch_until: None,
                task_id: None,
                title: Some(format!("Long descriptive title for commit number {i}")),
                impact: None,
                owner: Some("alice".into()),
                owner_expires_at: None,
                owner_transfers: 0,
                replaced_by: None,
                traceparent: Some("00-abcdef-1234-01".into()),
            });
        }
        let expected_stats = qs.compute_stats();
        save_queue_state_locked(&paths, None, &qs, 5).unwrap();

        let img = load_ledger_image(&paths).unwrap();
        assert_eq!(img.landed_tombstones.len(), 150 - 64);
        assert_eq!(img.queue_state.as_ref().unwrap().items.len(), 64);

        let hydrated = load_queue_state(&paths).unwrap().unwrap();
        assert_eq!(hydrated.items.len(), 150);
        assert_eq!(hydrated.compute_stats(), expected_stats);
    }
}
