//! Pure sans-IO irreducible `Ledger` state machine for `git-mq`.
//!
//! Zero filesystem, process, network, or wall-clock I/O lives in this module.
//! Every transition is validated by [`step`], fenced by monotonic `epoch`,
//! and exhaustively checked by the native Rust BFS prover in `#[cfg(test)]`.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const DEFAULT_MAX_TRANSFERS: u8 = 2;
pub const DEFAULT_MAX_OVERTAKES: u8 = 2;

/// Terminal absorbing outcome of a closed lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Landed,
    Archived,
    Cancelled,
}

/// Exclusive runner claim on a `Queued` lease (slow lane, fast lane, or remote worker).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LaneClaim {
    pub lane_id: String,
    pub deadline: u64,
    #[serde(default)]
    pub overtakes: u8,
}

/// Closed 5-phase algebraic state machine. Illegal field combinations are unrepresentable.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum LeasePhase {
    Working {
        owner: String,
        deadline: u64,
        #[serde(default)]
        dirty: bool,
    },
    Queued {
        sha: String,
        submitter: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lane: Option<LaneClaim>,
    },
    Failed {
        sha: String,
        owner: String,
        deadline: u64,
        card: String,
    },
    Abandoned {
        snapshot: String,
        card: String,
    },
    Closed {
        outcome: Outcome,
    },
}

impl LeasePhase {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Working { .. } => "working",
            Self::Queued { lane: None, .. } => "queued",
            Self::Queued { lane: Some(_), .. } => "testing",
            Self::Failed { .. } => "failed",
            Self::Abandoned { .. } => "abandoned",
            Self::Closed { .. } => "closed",
        }
    }

    pub fn is_closed(&self) -> bool {
        matches!(self, Self::Closed { .. })
    }

    pub fn is_landed(&self) -> bool {
        matches!(self, Self::Closed { outcome: Outcome::Landed })
    }

    pub fn owner(&self) -> Option<&str> {
        match self {
            Self::Working { owner, .. } | Self::Failed { owner, .. } => Some(owner.as_str()),
            Self::Queued { .. } | Self::Abandoned { .. } | Self::Closed { .. } => None,
        }
    }

    pub fn lane(&self) -> Option<&LaneClaim> {
        match self {
            Self::Queued { lane, .. } => lane.as_ref(),
            _ => None,
        }
    }
}

/// One unified deliverable lease tracked in the `Ledger`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Lease {
    pub id: String,
    pub epoch: u64,
    #[serde(default)]
    pub deps: Vec<String>,
    #[serde(default)]
    pub transfers: u8,
    pub phase: LeasePhase,
}

/// Command submitted to [`step`]. Every mutating command carries `expected` epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cmd {
    pub id: String,
    pub expected: u64,
    pub kind: CmdKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum CmdKind {
    Create {
        deps: Vec<String>,
        owner: String,
        deadline: u64,
    },
    MarkDirty {
        dirty: bool,
    },
    Renew {
        actor: String,
        deadline: u64,
    },
    Submit {
        sha: String,
    },
    ClaimLane {
        lane_id: String,
        deadline: u64,
        /// When set, this fast-lane claim overtakes the named in-flight slow lease.
        overtake_of: Option<String>,
    },
    ReleaseLane {
        lane_id: String,
    },
    Land {
        lane_id: String,
    },
    Quarantine {
        lane_id: String,
        card: String,
        deadline: u64,
    },
    Fix {
        actor: String,
        new_sha: String,
    },
    Transfer {
        new_owner: String,
        deadline: u64,
    },
    Cancel {
        actor: String,
    },
    Withdraw {
        actor: String,
    },
    Expire {
        snapshot: String,
        card: String,
    },
    ClaimAbandoned {
        owner: String,
        deadline: u64,
    },
    Discard,
    ReapExpired,
}

impl CmdKind {
    pub fn op_name(&self) -> &'static str {
        match self {
            Self::Create { .. } => "create",
            Self::MarkDirty { .. } => "mark_dirty",
            Self::Renew { .. } => "renew",
            Self::Submit { .. } => "submit",
            Self::ClaimLane { .. } => "claim_lane",
            Self::ReleaseLane { .. } => "release_lane",
            Self::Land { .. } => "land",
            Self::Quarantine { .. } => "quarantine",
            Self::Fix { .. } => "fix",
            Self::Transfer { .. } => "transfer",
            Self::Cancel { .. } => "cancel",
            Self::Withdraw { .. } => "withdraw",
            Self::Expire { .. } => "expire",
            Self::ClaimAbandoned { .. } => "claim_abandoned",
            Self::Discard => "discard",
            Self::ReapExpired => "reap_expired",
        }
    }
}

/// Typed rejection returned by [`step`]. On rejection, the `Ledger` is untouched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reject {
    AlreadyExists,
    NotFound,
    StaleEpoch,
    IllegalTransition,
    DepMissingOrClosed,
    DepCycle,
    DepNotLanded,
    HasLiveDependent,
    NotOwner,
    NotExpired,
    OwnerExpired,
    TransferLimit,
    LaneBusy,
    WrongLane,
    OvertakeCapHit,
    BadOvertakeTarget,
}

impl Reject {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AlreadyExists => "already_exists",
            Self::NotFound => "not_found",
            Self::StaleEpoch => "stale_epoch",
            Self::IllegalTransition => "illegal_transition",
            Self::DepMissingOrClosed => "dep_missing_or_closed",
            Self::DepCycle => "dep_cycle",
            Self::DepNotLanded => "dep_not_landed",
            Self::HasLiveDependent => "has_live_dependent",
            Self::NotOwner => "not_owner",
            Self::NotExpired => "not_expired",
            Self::OwnerExpired => "owner_expired",
            Self::TransferLimit => "transfer_limit",
            Self::LaneBusy => "lane_busy",
            Self::WrongLane => "wrong_lane",
            Self::OvertakeCapHit => "overtake_cap_hit",
            Self::BadOvertakeTarget => "bad_overtake_target",
        }
    }
}

/// Atomic state delta appended as one CRC-framed record to `ledger.log`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delta {
    pub seq: u64,
    pub ts: u64,
    pub op: String,
    pub updated: Vec<Lease>,
}

/// Phase counts used for SRE Saturation reporting.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhaseCounts {
    pub working: usize,
    pub queued: usize,
    pub testing: usize,
    pub failed: usize,
    pub abandoned: usize,
    pub closed_landed: usize,
    pub closed_archived: usize,
    pub closed_cancelled: usize,
}

/// Complete authoritative state of the pure `Ledger`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Ledger {
    pub seq: u64,
    pub max_transfers: u8,
    pub max_overtakes: u8,
    pub leases: BTreeMap<String, Lease>,
}

impl Default for Ledger {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_TRANSFERS, DEFAULT_MAX_OVERTAKES)
    }
}

impl Ledger {
    pub fn new(max_transfers: u8, max_overtakes: u8) -> Self {
        Self {
            seq: 0,
            max_transfers,
            max_overtakes,
            leases: BTreeMap::new(),
        }
    }

    pub fn get(&self, id: &str) -> Option<&Lease> {
        self.leases.get(id)
    }

    pub fn deps_landed(&self, lease: &Lease) -> bool {
        lease
            .deps
            .iter()
            .all(|d| self.leases.get(d).is_some_and(|p| p.phase.is_landed()))
    }

    pub fn has_live_dependent(&self, id: &str) -> bool {
        self.leases
            .values()
            .any(|l| !l.phase.is_closed() && l.deps.iter().any(|d| d == id))
    }

    /// Return all non-closed descendants of `root` (including transitive dependents).
    pub fn live_descendants(&self, root: &str) -> Vec<String> {
        let mut out = BTreeSet::new();
        let mut stack = vec![root.to_string()];
        while let Some(cur) = stack.pop() {
            for lease in self.leases.values() {
                if !lease.phase.is_closed()
                    && lease.deps.iter().any(|d| d == &cur)
                    && out.insert(lease.id.clone())
                {
                    stack.push(lease.id.clone());
                }
            }
        }
        out.into_iter().collect()
    }

    pub fn phase_counts(&self) -> PhaseCounts {
        let mut c = PhaseCounts::default();
        for lease in self.leases.values() {
            match &lease.phase {
                LeasePhase::Working { .. } => c.working += 1,
                LeasePhase::Queued { lane: None, .. } => c.queued += 1,
                LeasePhase::Queued { lane: Some(_), .. } => c.testing += 1,
                LeasePhase::Failed { .. } => c.failed += 1,
                LeasePhase::Abandoned { .. } => c.abandoned += 1,
                LeasePhase::Closed { outcome: Outcome::Landed } => c.closed_landed += 1,
                LeasePhase::Closed { outcome: Outcome::Archived } => c.closed_archived += 1,
                LeasePhase::Closed { outcome: Outcome::Cancelled } => c.closed_cancelled += 1,
            }
        }
        c
    }

    pub fn max_active_overtakes(&self) -> u8 {
        self.leases
            .values()
            .filter_map(|l| l.phase.lane().map(|lc| lc.overtakes))
            .max()
            .unwrap_or(0)
    }

    /// Apply a previously validated [`Delta`] to this `Ledger`.
    pub fn apply(&mut self, delta: &Delta) {
        self.seq = delta.seq;
        for lease in &delta.updated {
            self.leases.insert(lease.id.clone(), lease.clone());
        }
    }

    fn dep_would_cycle(&self, id: &str, deps: &[String]) -> bool {
        if deps.iter().any(|d| d == id) {
            return true;
        }
        let mut seen = BTreeSet::new();
        let mut stack: Vec<&str> = deps.iter().map(String::as_str).collect();
        while let Some(cur) = stack.pop() {
            if cur == id {
                return true;
            }
            if !seen.insert(cur) {
                continue;
            }
            if let Some(parent) = self.leases.get(cur) {
                for next in &parent.deps {
                    stack.push(next.as_str());
                }
            }
        }
        false
    }
}

fn next_epoch(cur: u64) -> Result<u64, Reject> {
    cur.checked_add(1).ok_or(Reject::IllegalTransition)
}

/// Pure, sans-IO state-machine transition function.
///
/// Validates fencing `epoch`, `LeasePhase` legality, DAG order, TTL bounds, and overtake caps.
/// Returns a minimal [`Delta`] containing only the modified lease(s), or a typed [`Reject`].
pub fn step(ledger: &Ledger, now: u64, cmd: Cmd) -> Result<Delta, Reject> {
    let next_seq = ledger.seq.checked_add(1).ok_or(Reject::IllegalTransition)?;
    let op = cmd.kind.op_name().to_string();

    if let CmdKind::Create {
        deps,
        owner,
        deadline,
    } = cmd.kind
    {
        return step_create(ledger, now, next_seq, op, cmd.id, cmd.expected, deps, owner, deadline);
    }

    let cur = ledger.get(&cmd.id).ok_or(Reject::NotFound)?;
    if cur.epoch != cmd.expected {
        return Err(Reject::StaleEpoch);
    }
    if cur.phase.is_closed() {
        return Err(Reject::IllegalTransition);
    }

    let mut updated = Vec::new();
    let (next_lease, cascade_cancel) = match &cur.phase {
        LeasePhase::Working { .. } => (step_working(ledger, cur, now, cmd.kind)?, false),
        LeasePhase::Queued { .. } => step_queued(ledger, cur, now, cmd.kind, &mut updated)?,
        LeasePhase::Failed { .. } => step_failed(ledger, cur, now, cmd.kind)?,
        LeasePhase::Abandoned { .. } => (step_abandoned(ledger, cur, cmd.kind)?, false),
        LeasePhase::Closed { .. } => return Err(Reject::IllegalTransition),
    };

    updated.push(next_lease);
    if cascade_cancel {
        append_cascade_cancels(ledger, &cur.id, &mut updated)?;
    }

    Ok(Delta {
        seq: next_seq,
        ts: now,
        op,
        updated,
    })
}

#[allow(clippy::too_many_arguments)]
fn step_create(
    ledger: &Ledger,
    now: u64,
    next_seq: u64,
    op: String,
    id: String,
    expected: u64,
    deps: Vec<String>,
    owner: String,
    deadline: u64,
) -> Result<Delta, Reject> {
    if ledger.leases.contains_key(&id) {
        return Err(Reject::AlreadyExists);
    }
    if expected != 0 {
        return Err(Reject::StaleEpoch);
    }
    if ledger.dep_would_cycle(&id, &deps) {
        return Err(Reject::DepCycle);
    }
    for d in &deps {
        match ledger.leases.get(d) {
            None => return Err(Reject::DepMissingOrClosed),
            Some(parent) => {
                if matches!(
                    parent.phase,
                    LeasePhase::Closed {
                        outcome: Outcome::Archived | Outcome::Cancelled
                    }
                ) {
                    return Err(Reject::DepMissingOrClosed);
                }
            }
        }
    }
    let created = Lease {
        id,
        epoch: 1,
        deps,
        transfers: 0,
        phase: LeasePhase::Working {
            owner,
            deadline,
            dirty: false,
        },
    };
    Ok(Delta {
        seq: next_seq,
        ts: now,
        op,
        updated: vec![created],
    })
}

fn step_working(ledger: &Ledger, cur: &Lease, now: u64, kind: CmdKind) -> Result<Lease, Reject> {
    let LeasePhase::Working {
        owner,
        deadline,
        dirty,
    } = &cur.phase
    else {
        return Err(Reject::IllegalTransition);
    };
    let next_phase = match kind {
        CmdKind::MarkDirty { dirty: new_dirty } => LeasePhase::Working {
            owner: owner.clone(),
            deadline: *deadline,
            dirty: new_dirty,
        },
        CmdKind::Renew {
            actor,
            deadline: new_dl,
        } => {
            if actor != *owner {
                return Err(Reject::NotOwner);
            }
            if now >= *deadline {
                return Err(Reject::OwnerExpired);
            }
            LeasePhase::Working {
                owner: owner.clone(),
                deadline: (*deadline).max(new_dl),
                dirty: *dirty,
            }
        }
        CmdKind::Submit { sha } => LeasePhase::Queued {
            sha,
            submitter: owner.clone(),
            lane: None,
        },
        CmdKind::Expire { snapshot, card } => {
            if now < *deadline {
                return Err(Reject::NotExpired);
            }
            if !*dirty && !ledger.has_live_dependent(&cur.id) {
                LeasePhase::Closed {
                    outcome: Outcome::Cancelled,
                }
            } else {
                LeasePhase::Abandoned { snapshot, card }
            }
        }
        CmdKind::Discard => {
            if ledger.has_live_dependent(&cur.id) {
                return Err(Reject::HasLiveDependent);
            }
            let outcome = if *dirty {
                Outcome::Archived
            } else {
                Outcome::Cancelled
            };
            LeasePhase::Closed { outcome }
        }
        _ => return Err(Reject::IllegalTransition),
    };
    Ok(Lease {
        epoch: next_epoch(cur.epoch)?,
        phase: next_phase,
        ..cur.clone()
    })
}

fn step_queued(
    ledger: &Ledger,
    cur: &Lease,
    now: u64,
    kind: CmdKind,
    updated: &mut Vec<Lease>,
) -> Result<(Lease, bool), Reject> {
    let LeasePhase::Queued {
        sha,
        submitter,
        lane,
    } = &cur.phase
    else {
        return Err(Reject::IllegalTransition);
    };
    match kind {
        CmdKind::ClaimLane {
            lane_id,
            deadline,
            overtake_of,
        } => {
            let next = step_claim_lane(
                ledger,
                cur,
                now,
                sha,
                submitter,
                lane.as_ref(),
                lane_id,
                deadline,
                overtake_of.as_deref(),
                updated,
            )?;
            Ok((next, false))
        }
        CmdKind::ReleaseLane { lane_id } => {
            let active_lane = lane.as_ref().ok_or(Reject::IllegalTransition)?;
            if active_lane.lane_id != lane_id && now < active_lane.deadline {
                return Err(Reject::WrongLane);
            }
            Ok((
                Lease {
                    epoch: next_epoch(cur.epoch)?,
                    phase: LeasePhase::Queued {
                        sha: sha.clone(),
                        submitter: submitter.clone(),
                        lane: None,
                    },
                    ..cur.clone()
                },
                false,
            ))
        }
        CmdKind::Land { lane_id } => {
            let active_lane = lane.as_ref().ok_or(Reject::IllegalTransition)?;
            if active_lane.lane_id != lane_id {
                return Err(Reject::WrongLane);
            }
            if !ledger.deps_landed(cur) {
                return Err(Reject::DepNotLanded);
            }
            Ok((
                Lease {
                    epoch: next_epoch(cur.epoch)?,
                    phase: LeasePhase::Closed {
                        outcome: Outcome::Landed,
                    },
                    ..cur.clone()
                },
                false,
            ))
        }
        CmdKind::Quarantine {
            lane_id,
            card,
            deadline,
        } => {
            let active_lane = lane.as_ref().ok_or(Reject::IllegalTransition)?;
            if active_lane.lane_id != lane_id {
                return Err(Reject::WrongLane);
            }
            Ok((
                Lease {
                    epoch: next_epoch(cur.epoch)?,
                    phase: LeasePhase::Failed {
                        sha: sha.clone(),
                        owner: submitter.clone(),
                        deadline,
                        card,
                    },
                    ..cur.clone()
                },
                false,
            ))
        }
        CmdKind::Withdraw { actor } => {
            if actor != *submitter {
                return Err(Reject::NotOwner);
            }
            Ok((
                Lease {
                    epoch: next_epoch(cur.epoch)?,
                    phase: LeasePhase::Closed {
                        outcome: Outcome::Cancelled,
                    },
                    ..cur.clone()
                },
                true,
            ))
        }
        _ => Err(Reject::IllegalTransition),
    }
}

#[allow(clippy::too_many_arguments)]
fn step_claim_lane(
    ledger: &Ledger,
    cur: &Lease,
    now: u64,
    sha: &str,
    submitter: &str,
    lane: Option<&LaneClaim>,
    lane_id: String,
    deadline: u64,
    overtake_of: Option<&str>,
    updated: &mut Vec<Lease>,
) -> Result<Lease, Reject> {
    if !ledger.deps_landed(cur) {
        return Err(Reject::DepNotLanded);
    }
    if let Some(existing) = lane {
        if now < existing.deadline {
            return Err(Reject::LaneBusy);
        }
    }
    if let Some(slow_id) = overtake_of {
        bump_overtake_target(ledger, cur, slow_id, updated)?;
    }
    Ok(Lease {
        epoch: next_epoch(cur.epoch)?,
        phase: LeasePhase::Queued {
            sha: sha.to_string(),
            submitter: submitter.to_string(),
            lane: Some(LaneClaim {
                lane_id,
                deadline,
                overtakes: 0,
            }),
        },
        ..cur.clone()
    })
}

fn bump_overtake_target(
    ledger: &Ledger,
    cur: &Lease,
    slow_id: &str,
    updated: &mut Vec<Lease>,
) -> Result<(), Reject> {
    if slow_id == cur.id {
        return Err(Reject::BadOvertakeTarget);
    }
    let slow = ledger.get(slow_id).ok_or(Reject::BadOvertakeTarget)?;
    let LeasePhase::Queued {
        sha: slow_sha,
        submitter: slow_sub,
        lane: Some(slow_lane),
    } = &slow.phase
    else {
        return Err(Reject::BadOvertakeTarget);
    };
    if slow_lane.overtakes >= ledger.max_overtakes {
        return Err(Reject::OvertakeCapHit);
    }
    let mut bumped = slow_lane.clone();
    bumped.overtakes += 1;
    updated.push(Lease {
        epoch: next_epoch(slow.epoch)?,
        phase: LeasePhase::Queued {
            sha: slow_sha.clone(),
            submitter: slow_sub.clone(),
            lane: Some(bumped),
        },
        ..slow.clone()
    });
    Ok(())
}

fn step_failed(
    ledger: &Ledger,
    cur: &Lease,
    now: u64,
    kind: CmdKind,
) -> Result<(Lease, bool), Reject> {
    let LeasePhase::Failed {
        sha,
        owner,
        deadline,
        card,
    } = &cur.phase
    else {
        return Err(Reject::IllegalTransition);
    };
    match kind {
        CmdKind::Renew {
            actor,
            deadline: new_dl,
        } => {
            if actor != *owner {
                return Err(Reject::NotOwner);
            }
            if now >= *deadline {
                return Err(Reject::OwnerExpired);
            }
            Ok((
                Lease {
                    epoch: next_epoch(cur.epoch)?,
                    phase: LeasePhase::Failed {
                        sha: sha.clone(),
                        owner: owner.clone(),
                        deadline: (*deadline).max(new_dl),
                        card: card.clone(),
                    },
                    ..cur.clone()
                },
                false,
            ))
        }
        CmdKind::Fix { actor, new_sha } => {
            if actor != *owner {
                return Err(Reject::NotOwner);
            }
            if now >= *deadline {
                return Err(Reject::OwnerExpired);
            }
            Ok((
                Lease {
                    epoch: next_epoch(cur.epoch)?,
                    phase: LeasePhase::Queued {
                        sha: new_sha,
                        submitter: owner.clone(),
                        lane: None,
                    },
                    ..cur.clone()
                },
                false,
            ))
        }
        CmdKind::Transfer {
            new_owner,
            deadline: new_dl,
        } => {
            if now >= *deadline {
                return Err(Reject::OwnerExpired);
            }
            if new_owner == *owner {
                return Err(Reject::IllegalTransition);
            }
            if cur.transfers >= ledger.max_transfers {
                return Err(Reject::TransferLimit);
            }
            Ok((
                Lease {
                    epoch: next_epoch(cur.epoch)?,
                    transfers: cur.transfers + 1,
                    phase: LeasePhase::Failed {
                        sha: sha.clone(),
                        owner: new_owner,
                        deadline: (*deadline).max(new_dl),
                        card: card.clone(),
                    },
                    ..cur.clone()
                },
                false,
            ))
        }
        CmdKind::Cancel { actor } => {
            if actor != *owner {
                return Err(Reject::NotOwner);
            }
            Ok((
                Lease {
                    epoch: next_epoch(cur.epoch)?,
                    phase: LeasePhase::Closed {
                        outcome: Outcome::Cancelled,
                    },
                    ..cur.clone()
                },
                true,
            ))
        }
        CmdKind::ReapExpired => {
            if now < *deadline {
                return Err(Reject::NotExpired);
            }
            Ok((
                Lease {
                    epoch: next_epoch(cur.epoch)?,
                    phase: LeasePhase::Closed {
                        outcome: Outcome::Cancelled,
                    },
                    ..cur.clone()
                },
                true,
            ))
        }
        _ => Err(Reject::IllegalTransition),
    }
}

fn step_abandoned(ledger: &Ledger, cur: &Lease, kind: CmdKind) -> Result<Lease, Reject> {
    let next_phase = match kind {
        CmdKind::ClaimAbandoned { owner, deadline } => LeasePhase::Working {
            owner,
            deadline,
            dirty: true,
        },
        CmdKind::Discard => {
            if ledger.has_live_dependent(&cur.id) {
                return Err(Reject::HasLiveDependent);
            }
            LeasePhase::Closed {
                outcome: Outcome::Archived,
            }
        }
        _ => return Err(Reject::IllegalTransition),
    };
    Ok(Lease {
        epoch: next_epoch(cur.epoch)?,
        phase: next_phase,
        ..cur.clone()
    })
}

fn append_cascade_cancels(
    ledger: &Ledger,
    root_id: &str,
    updated: &mut Vec<Lease>,
) -> Result<(), Reject> {
    for desc_id in ledger.live_descendants(root_id) {
        if let Some(child) = ledger.get(&desc_id) {
            updated.push(Lease {
                epoch: next_epoch(child.epoch)?,
                phase: LeasePhase::Closed {
                    outcome: Outcome::Cancelled,
                },
                ..child.clone()
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashSet, VecDeque};

    fn assert_state_invariants(ledger: &Ledger) {
        for lease in ledger.leases.values() {
            // 1. SingleOwner & Closed cleanliness
            if lease.phase.is_closed() {
                assert!(lease.phase.owner().is_none(), "closed lease has owner");
                assert!(lease.phase.lane().is_none(), "closed lease has lane");
            }
            // 2. BoundedTransfers
            assert!(
                lease.transfers <= ledger.max_transfers,
                "transfer limit exceeded"
            );
            // 3. BoundedOvertakes
            if let Some(lc) = lease.phase.lane() {
                assert!(
                    lc.overtakes <= ledger.max_overtakes,
                    "overtake cap exceeded"
                );
            }
            // 4. DAGLandingOrder
            if lease.phase.is_landed() {
                for d in &lease.deps {
                    let parent = ledger.get(d).expect("dep must exist");
                    assert!(
                        parent.phase.is_landed(),
                        "child '{}' landed before parent '{}'",
                        lease.id,
                        d
                    );
                }
            }
            // 5. NoOrphanedLiveChild
            if !lease.phase.is_closed() {
                for d in &lease.deps {
                    let parent = ledger.get(d).expect("dep must exist");
                    assert!(
                        !matches!(
                            parent.phase,
                            LeasePhase::Closed {
                                outcome: Outcome::Archived | Outcome::Cancelled
                            }
                        ),
                        "live child '{}' has non-landed closed parent '{}'",
                        lease.id,
                        d
                    );
                }
            }
        }
    }

    fn assert_step_invariants(before: &Ledger, after: &Ledger, now: u64, delta: &Delta) {
        assert_eq!(after.seq, before.seq + 1, "seq must increment by 1");
        for updated in &delta.updated {
            if let Some(prev) = before.get(&updated.id) {
                // 6. MonotonicEpoch
                assert_eq!(
                    updated.epoch,
                    prev.epoch + 1,
                    "epoch must increment strictly by 1"
                );
                // 7. AbsorbingClosed
                assert!(!prev.phase.is_closed(), "closed lease mutated");
                // 8. NoResurrection for expired Failed leases
                if let LeasePhase::Failed { deadline, .. } = prev.phase {
                    if now >= deadline {
                        assert_eq!(
                            updated.phase,
                            LeasePhase::Closed {
                                outcome: Outcome::Cancelled
                            },
                            "expired Failed lease resurrected into {:?}",
                            updated.phase
                        );
                    }
                }
            } else {
                assert_eq!(updated.epoch, 1);
            }
        }
    }

    /// Exhaustive native Rust BFS prover directly over production `step()`.
    /// Explores a 2-lease parent->child DAG (`p` -> `c`) plus an independent fast-lane lease `f`,
    /// 2 agents (`a1`, `a2`), 2 lanes (`slow`, `fast`), live/expired clocks (`now in {5, 15}`),
    /// and verifies all 8 safety invariants on every reachable state and transition.
    #[test]
    fn bfs_proves_all_ledger_safety_invariants() {
        let mut init = Ledger::new(1, 1);
        for (id, deps, owner) in [
            ("p", vec![], "a1"),
            ("c", vec!["p".to_string()], "a2"),
            ("f", vec![], "a1"),
        ] {
            let d = step(
                &init,
                0,
                Cmd {
                    id: id.into(),
                    expected: 0,
                    kind: CmdKind::Create {
                        deps,
                        owner: owner.into(),
                        deadline: 10,
                    },
                },
            )
            .expect("create init lease");
            init.apply(&d);
        }
        // Reset seq to 0 for compact quotient state hashing (seq is monotonic history).
        let quotient = |l: &Ledger| -> BTreeMap<String, (u8, LeasePhase)> {
            l.leases
                .iter()
                .map(|(k, v)| (k.clone(), (v.transfers, v.phase.clone())))
                .collect()
        };

        let mut seen = HashSet::new();
        let mut queue = VecDeque::new();
        seen.insert(quotient(&init));
        queue.push_back(init);

        let mut transitions_checked = 0usize;
        while let Some(state) = queue.pop_front() {
            assert_state_invariants(&state);
            let ids: Vec<String> = state.leases.keys().cloned().collect();
            for id in &ids {
                let lease = state.get(id).unwrap();
                let exp = lease.epoch;
                // Stale-epoch fence check on every state.
                assert_eq!(
                    step(
                        &state,
                        5,
                        Cmd {
                            id: id.clone(),
                            expected: exp.saturating_sub(1),
                            kind: CmdKind::Discard,
                        },
                    ),
                    Err(Reject::StaleEpoch)
                );

                let candidate_cmds: Vec<(u64, CmdKind)> = vec![
                    (5, CmdKind::MarkDirty { dirty: true }),
                    (5, CmdKind::Submit { sha: "s1".into() }),
                    (
                        5,
                        CmdKind::ClaimLane {
                            lane_id: "slow".into(),
                            deadline: 10,
                            overtake_of: None,
                        },
                    ),
                    (
                        5,
                        CmdKind::ClaimLane {
                            lane_id: "fast".into(),
                            deadline: 10,
                            overtake_of: Some("p".into()),
                        },
                    ),
                    (
                        5,
                        CmdKind::ReleaseLane {
                            lane_id: "slow".into(),
                        },
                    ),
                    (
                        15,
                        CmdKind::ReleaseLane {
                            lane_id: "slow".into(),
                        },
                    ),
                    (
                        5,
                        CmdKind::Land {
                            lane_id: "slow".into(),
                        },
                    ),
                    (
                        5,
                        CmdKind::Land {
                            lane_id: "fast".into(),
                        },
                    ),
                    (
                        5,
                        CmdKind::Quarantine {
                            lane_id: "slow".into(),
                            card: "fail".into(),
                            deadline: 10,
                        },
                    ),
                    (
                        5,
                        CmdKind::Fix {
                            actor: "a1".into(),
                            new_sha: "s2".into(),
                        },
                    ),
                    (
                        15,
                        CmdKind::Fix {
                            actor: "a1".into(),
                            new_sha: "s2".into(),
                        },
                    ),
                    (
                        5,
                        CmdKind::Transfer {
                            new_owner: "a2".into(),
                            deadline: 10,
                        },
                    ),
                    (
                        15,
                        CmdKind::Transfer {
                            new_owner: "a2".into(),
                            deadline: 10,
                        },
                    ),
                    (
                        5,
                        CmdKind::Cancel {
                            actor: "a1".into(),
                        },
                    ),
                    (
                        5,
                        CmdKind::Withdraw {
                            actor: "a1".into(),
                        },
                    ),
                    (
                        15,
                        CmdKind::Expire {
                            snapshot: "snap".into(),
                            card: "abandoned".into(),
                        },
                    ),
                    (
                        5,
                        CmdKind::ClaimAbandoned {
                            owner: "a2".into(),
                            deadline: 10,
                        },
                    ),
                    (5, CmdKind::Discard),
                    (15, CmdKind::ReapExpired),
                ];

                for (now, kind) in candidate_cmds {
                    let res = step(
                        &state,
                        now,
                        Cmd {
                            id: id.clone(),
                            expected: exp,
                            kind,
                        },
                    );
                    if let Ok(delta) = res {
                        transitions_checked += 1;
                        let mut next = state.clone();
                        next.apply(&delta);
                        assert_step_invariants(&state, &next, now, &delta);
                        if seen.insert(quotient(&next)) {
                            queue.push_back(next);
                        }
                    }
                }
            }
        }

        assert!(
            seen.len() >= 100 && transitions_checked >= 500,
            "BFS explored too few states: states={} transitions={}",
            seen.len(),
            transitions_checked
        );
    }

    #[test]
    fn slow_lane_cannot_clobber_live_fast_lane_claim() {
        let mut ledger = Ledger::default();
        let d1 = step(
            &ledger,
            1,
            Cmd {
                id: "fast-item".into(),
                expected: 0,
                kind: CmdKind::Create {
                    deps: vec![],
                    owner: "a1".into(),
                    deadline: 100,
                },
            },
        )
        .unwrap();
        ledger.apply(&d1);

        let d2 = step(
            &ledger,
            2,
            Cmd {
                id: "fast-item".into(),
                expected: 1,
                kind: CmdKind::Submit { sha: "abc".into() },
            },
        )
        .unwrap();
        ledger.apply(&d2);

        let d3 = step(
            &ledger,
            3,
            Cmd {
                id: "fast-item".into(),
                expected: 2,
                kind: CmdKind::ClaimLane {
                    lane_id: "fast".into(),
                    deadline: 60,
                    overtake_of: None,
                },
            },
        )
        .unwrap();
        ledger.apply(&d3);

        // Slow lane tries to reset `fast-item` while fast lane is still live (now=10 < deadline=60).
        let err = step(
            &ledger,
            10,
            Cmd {
                id: "fast-item".into(),
                expected: 3,
                kind: CmdKind::ReleaseLane {
                    lane_id: "slow".into(),
                },
            },
        )
        .unwrap_err();
        assert_eq!(err, Reject::WrongLane);

        // Once fast lane's deadline expires (now=60), recovery succeeds.
        let d4 = step(
            &ledger,
            60,
            Cmd {
                id: "fast-item".into(),
                expected: 3,
                kind: CmdKind::ReleaseLane {
                    lane_id: "slow".into(),
                },
            },
        )
        .unwrap();
        ledger.apply(&d4);
        assert!(ledger.get("fast-item").unwrap().phase.lane().is_none());
    }
}
