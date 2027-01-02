use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};

use crate::core::impact::{are_independent, ImpactMode, ItemImpact};
use crate::core::state::{ItemState, Priority, QueueItem};

/// Result of inspecting the queue for the next runnable batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulePlan {
    /// Ordered batch of item IDs ready to apply and verify together.
    /// Every dependency of an item in `batch` is either already `Landed`
    /// or appears earlier in `batch`.
    pub batch: Vec<String>,
    /// Number of non-held `Queued` items currently runnable (not blocked on unsubmitted
    /// pending leases, quarantined failures, missing targets, cancellations, or cycles).
    pub ready_count: usize,
    /// Queued items parked behind an ancestor quarantined with an active (owned) failure or an
    /// unresolved missing target: `(item, blocking ancestor)`. They stay `Queued` and are never
    /// batched (`formal/tla/StackOwnership.tla`: descendants hold, no DepFailed, zero spin).
    pub blocked: Vec<(String, String)>,
    /// Queued items whose ancestor was cancelled/reaped with no replacement:
    /// `(item, cancelled ancestor)`. Drain cancels them (cascade safety net).
    pub dep_cancelled: Vec<(String, String)>,
    /// Queued items participating in a dependency cycle.
    pub dep_cycles: Vec<String>,
}

/// Configuration parameters governing graph-aware batch ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImpactSchedulePolicy {
    /// Maximum `verify` target count eligible for SJF fast-lane selection (`0` disables).
    pub fast_lane_max_targets: usize,
    /// Maximum seconds a barrier or heavy item waits before bypassing faster items (`0` disables).
    pub max_defer_secs: u64,
}

impl Default for ImpactSchedulePolicy {
    fn default() -> Self {
        Self {
            fast_lane_max_targets: 16,
            max_defer_secs: 300,
        }
    }
}

/// Compute effective batch size with adaptive narrowing after consecutive failures.
pub fn adaptive_batch_size(configured: usize, adaptive: bool, consecutive_failures: u32) -> usize {
    let base = configured.max(1);
    if !adaptive || consecutive_failures == 0 {
        return base;
    }
    let shift = consecutive_failures.min(16);
    (base >> shift).max(1)
}

/// Decision on whether a single-item ready batch should pause briefly to coalesce incoming submits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoalesceDecision {
    DispatchNow,
    WaitSecs(u64),
}

/// Evaluate whether to sleep before dispatching a single-item batch.
///
/// Never sleeps when `High`/`Urgent` work is selected, when other ready items are already queued,
/// when `eff_batch <= 1`, or when `allow_coalesce` / `coalesce_secs` disables waiting.
pub fn decide_coalesce(
    allow_coalesce: bool,
    already_coalesced: bool,
    coalesce_secs: u64,
    eff_batch: usize,
    plan: &SchedulePlan,
    items: &[QueueItem],
    now_secs: u64,
) -> CoalesceDecision {
    if !allow_coalesce
        || already_coalesced
        || coalesce_secs == 0
        || eff_batch <= 1
        || plan.batch.len() != 1
        || plan.ready_count > 1
    {
        return CoalesceDecision::DispatchNow;
    }
    let Some(it) = items.iter().find(|i| i.id == plan.batch[0]) else {
        return CoalesceDecision::DispatchNow;
    };
    if it.priority > Priority::Normal {
        return CoalesceDecision::DispatchNow;
    }
    let age = now_secs.saturating_sub(it.submitted_at);
    if age >= coalesce_secs {
        CoalesceDecision::DispatchNow
    } else {
        CoalesceDecision::WaitSecs((coalesce_secs - age).min(coalesce_secs))
    }
}

/// Return true if an active coalesce sleep should wake early (paused, queue empty, batch full,
/// or a `High`/`Urgent` item became runnable).
pub fn coalesce_should_wake_early(
    paused: bool,
    eff_batch: usize,
    items: &[QueueItem],
    leases: &LeaseDepContext,
) -> bool {
    if paused {
        return true;
    }
    let plan = select_batch_with_leases(items, eff_batch.max(1), leases);
    if plan.batch.is_empty() || plan.ready_count >= eff_batch.max(1) {
        return true;
    }
    let by_id: HashMap<&str, Priority> =
        items.iter().map(|it| (it.id.as_str(), it.priority)).collect();
    plan.batch
        .iter()
        .any(|id| by_id.get(id.as_str()).is_some_and(|p| *p > Priority::Normal))
}

/// Resolution context mapping workspace/lease names and replacement tombstones in `after` to live
/// queue items or lease states.
#[derive(Debug, Clone, Default)]
pub struct LeaseDepContext {
    /// Active or Claimable leases that have not yet submitted an item: dependents stay Queued.
    pub pending_leases: HashSet<String>,
    /// Leases that have already landed on target: dependencies are immediately satisfied.
    pub landed_leases: HashSet<String>,
    /// Mapping from lease name -> latest submitted `QueueItem.id`.
    pub lease_to_item: HashMap<String, String>,
    /// Persisted replacement tombstones (`state.replacements`: superseded item ID -> replacement ID).
    pub replacements: BTreeMap<String, String>,
}

impl LeaseDepContext {
    /// Resolve a dependency entry (`after` token) through lease names and tombstones,
    /// returning the original string when no mapping applies.
    pub fn resolve_id<'a>(&'a self, dep: &'a str) -> &'a str {
        let mut cur = self.lease_to_item.get(dep).map(String::as_str).unwrap_or(dep);
        let mut seen: HashSet<&str> = HashSet::new();
        while seen.insert(cur) {
            if let Some(next) = self.replacements.get(cur) {
                if next.as_str() != cur {
                    cur = self
                        .lease_to_item
                        .get(next.as_str())
                        .map(String::as_str)
                        .unwrap_or(next.as_str());
                    continue;
                }
            }
            break;
        }
        cur
    }

    pub fn is_landed(&self, dep: &str) -> bool {
        self.landed_leases.contains(dep)
    }

    pub fn is_pending(&self, dep: &str) -> bool {
        !self.landed_leases.contains(dep)
            && !self.lease_to_item.contains_key(dep)
            && self.pending_leases.contains(dep)
    }
}

/// Why a `Pending` dependency is currently blocking admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DepBlocker {
    /// Waiting on an unsubmitted active/claimable worktree lease.
    PendingLease,
    /// Waiting on an upstream `Queued` or `Testing` item (or an item quarantined earlier in this bisect).
    UpstreamInFlight,
    /// Held behind an upstream ancestor with an owned active failure (`StackOwnership.tla`).
    QuarantinedFailure(String),
}

/// Why a `Missing` dependency cannot be satisfied right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingDepReason {
    /// Upstream ancestor was cancelled/abandoned without a `--replaces` replacement.
    Cancelled(String),
    /// Target ID does not exist in `items`, `leases`, or `replacements`.
    Unknown(String),
}

/// Unified dependency resolution result shared identically across `submit`, `scheduler`, `drain`,
/// `bisect`, and `overtakes` — guaranteeing the scheduler can never admit an item that drain rejects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DepResolution {
    Satisfied {
        canonical_id: String,
    },
    Pending {
        canonical_id: String,
        blocker: DepBlocker,
    },
    Missing {
        canonical_id: String,
        reason: MissingDepReason,
    },
    Cycle {
        canonical_id: String,
    },
}

impl DepResolution {
    pub fn is_satisfied(&self) -> bool {
        matches!(self, Self::Satisfied { .. })
    }

    pub fn canonical_id(&self) -> &str {
        match self {
            Self::Satisfied { canonical_id }
            | Self::Pending { canonical_id, .. }
            | Self::Missing { canonical_id, .. }
            | Self::Cycle { canonical_id } => canonical_id.as_str(),
        }
    }
}

/// Single-source-of-truth dependency resolver honoring live leases, reaped `item.lease_id`
/// mappings, live `QueueItem::replacement_id` (`replaced_by` + legacy `"replaced by <id>"`),
/// and pruned `QueueState::replacements` tombstones.
#[derive(Debug, Clone)]
pub struct DepResolver<'a> {
    by_id: HashMap<&'a str, &'a QueueItem>,
    pending_leases: HashSet<String>,
    landed_leases: HashSet<String>,
    lease_to_item: HashMap<Cow<'a, str>, Cow<'a, str>>,
    replacements: HashMap<Cow<'a, str>, Cow<'a, str>>,
}

enum TargetHop<'a> {
    LandedLease(&'a str),
    PendingLease(&'a str),
    Canonical(&'a str),
    Cycle(&'a str),
}

impl<'a> DepResolver<'a> {
    pub fn new(items: &'a [QueueItem], leases: &LeaseDepContext) -> Self {
        let by_id: HashMap<&'a str, &'a QueueItem> =
            items.iter().map(|i| (i.id.as_str(), i)).collect();
        let mut lease_to_item: HashMap<_, _> = leases
            .lease_to_item
            .iter()
            .map(|(k, v)| (Cow::Owned(k.clone()), Cow::Owned(v.clone())))
            .collect();
        let pending_leases = leases.pending_leases.clone();
        let landed_leases = leases.landed_leases.clone();

        // Supplement `lease_to_item` from `item.lease_id` so already-reaped leases still resolve
        // to their most recent `QueueItem.id`.
        let mut best_by_lease: HashMap<&str, (bool, u64, &str)> = HashMap::new();
        for item in items {
            if let Some(ref lid) = item.lease_id {
                if !lease_to_item.contains_key(lid.as_str())
                    && !pending_leases.contains(lid)
                    && !landed_leases.contains(lid)
                {
                    let non_cancelled =
                        !matches!(item.state, ItemState::Quarantined(r) if r.is_cancellation());
                    let cand = (non_cancelled, item.submitted_at, item.id.as_str());
                    let entry = best_by_lease.entry(lid.as_str()).or_insert(cand);
                    if (cand.0, cand.1) >= (entry.0, entry.1) {
                        *entry = cand;
                    }
                }
            }
        }
        for (lid, (_, _, item_id)) in best_by_lease {
            lease_to_item.insert(Cow::Borrowed(lid), Cow::Borrowed(item_id));
        }

        // Merge persisted tombstones (`leases.replacements`) with live `item.replacement_id()`.
        let mut replacements: HashMap<Cow<'a, str>, Cow<'a, str>> = leases
            .replacements
            .iter()
            .filter(|(k, v)| !k.is_empty() && !v.is_empty() && k != v)
            .map(|(k, v)| (Cow::Owned(k.clone()), Cow::Owned(v.clone())))
            .collect();
        for item in items {
            if let Some(next) = item.replacement_id() {
                replacements.insert(Cow::Borrowed(&item.id), Cow::Borrowed(next));
            }
        }

        Self {
            by_id,
            pending_leases,
            landed_leases,
            lease_to_item,
            replacements,
        }
    }

    pub fn by_id(&self) -> &HashMap<&'a str, &'a QueueItem> {
        &self.by_id
    }

    pub fn is_landed_lease(&self, token: &str) -> bool {
        self.landed_leases.contains(token)
    }

    pub fn is_pending_lease(&self, token: &str) -> bool {
        !self.landed_leases.contains(token)
            && !self.lease_to_item.contains_key(token)
            && self.pending_leases.contains(token)
    }

    /// Follow lease-name -> item-id and `--replaces` chains to the terminal canonical ID,
    /// detecting replacement cycles cleanly.
    fn hop_target<'b>(&'b self, raw_dep: &'b str) -> TargetHop<'b> {
        let mut cur = raw_dep;
        let mut seen: HashSet<&str> = HashSet::new();
        loop {
            if self.is_landed_lease(cur) {
                return TargetHop::LandedLease(cur);
            }
            if self.is_pending_lease(cur) {
                return TargetHop::PendingLease(cur);
            }
            let next = self
                .lease_to_item
                .get(cur)
                .map(AsRef::as_ref)
                .filter(|&id| id != cur)
                .or_else(|| {
                    self.replacements
                        .get(cur)
                        .map(AsRef::as_ref)
                        .filter(|&id| id != cur)
                });
            let Some(next) = next else {
                return TargetHop::Canonical(cur);
            };
            if !seen.insert(cur) {
                // Replacement cycle: report the initial canonical entry of the cycle.
                let start = self
                    .lease_to_item
                    .get(raw_dep)
                    .map(AsRef::as_ref)
                    .unwrap_or(raw_dep);
                return TargetHop::Cycle(start);
            }
            cur = next;
        }
    }

    /// Return the canonical target token for `dep` (following lease mappings and replacement
    /// chains, stopping cleanly if a replacement cycle is encountered).
    pub fn canonical_token(&self, dep: &str) -> String {
        self.canonical_str(dep).to_owned()
    }

    fn canonical_str<'b>(&'b self, dep: &'b str) -> &'b str {
        match self.hop_target(dep) {
            TargetHop::LandedLease(s)
            | TargetHop::PendingLease(s)
            | TargetHop::Canonical(s)
            | TargetHop::Cycle(s) => s,
        }
    }

    /// Check whether `start_id` participates in or reaches a cycle in the `--after` dependency DAG.
    pub fn has_after_cycle(&self, start_id: &str) -> bool {
        fn dfs<'b>(
            resolver: &'b DepResolver<'b>,
            curr: &'b str,
            visiting: &mut HashSet<&'b str>,
            visited: &mut HashSet<&'b str>,
        ) -> bool {
            if !visiting.insert(curr) {
                return true;
            }
            if let Some(item) = resolver.by_id.get(curr) {
                for dep in &item.after {
                    match resolver.hop_target(dep) {
                        TargetHop::LandedLease(_) | TargetHop::PendingLease(_) => continue,
                        TargetHop::Cycle(_) => {
                            // Note: a replacement cycle on a cancelled parent (`c1 <-> c2`) is an
                            // unreplaced cancelled parent, NOT an `--after` cycle unless `curr` is
                            // itself part of the `--after` cycle.
                            continue;
                        }
                        TargetHop::Canonical(next) => {
                            if !visited.contains(next) && dfs(resolver, next, visiting, visited) {
                                return true;
                            }
                        }
                    }
                }
            }
            visiting.remove(curr);
            visited.insert(curr);
            false
        }
        let mut visiting = HashSet::new();
        let mut visited = HashSet::new();
        dfs(self, start_id, &mut visiting, &mut visited)
    }

    /// Resolve a single dependency `dep` (optionally on behalf of `self_id`) against the currently
    /// `admitted` (already landed or earlier-in-batch) set and optional `quarantined_in_bisect`.
    pub fn resolve_dep(
        &self,
        self_id: Option<&str>,
        dep: &str,
        admitted: &HashSet<&str>,
        quarantined_in_bisect: Option<&HashSet<String>>,
    ) -> DepResolution {
        match self.hop_target(dep) {
            TargetHop::LandedLease(id) => DepResolution::Satisfied {
                canonical_id: id.into(),
            },
            TargetHop::PendingLease(id) => DepResolution::Pending {
                canonical_id: id.into(),
                blocker: DepBlocker::PendingLease,
            },
            TargetHop::Cycle(cyc_id) => {
                let cyc_id = String::from(cyc_id);
                // If the replacement cycle consists of cancelled items (`c1 <-> c2` where `c1` was
                // cancelled), treat it as an unreplaced cancelled ancestor for dependents, while
                // direct `submit` validation can also detect self/cycle issues.
                if let Some(it) = self.by_id.get(cyc_id.as_str()) {
                    if matches!(it.state, ItemState::Quarantined(r) if r.is_cancellation()) {
                        return DepResolution::Missing {
                            canonical_id: cyc_id.clone(),
                            reason: MissingDepReason::Cancelled(cyc_id),
                        };
                    }
                }
                DepResolution::Cycle {
                    canonical_id: cyc_id,
                }
            }
            TargetHop::Canonical(target) => {
                let target = String::from(target);
                if self_id.is_some_and(|sid| sid == target) {
                    return DepResolution::Cycle {
                        canonical_id: target,
                    };
                }
                if quarantined_in_bisect.is_some_and(|q| q.contains(&target)) {
                    return DepResolution::Pending {
                        canonical_id: target.clone(),
                        blocker: DepBlocker::QuarantinedFailure(target),
                    };
                }
                if admitted.contains(target.as_str()) {
                    return DepResolution::Satisfied {
                        canonical_id: target,
                    };
                }
                let Some(target_item) = self.by_id.get(target.as_str()) else {
                    return DepResolution::Missing {
                        canonical_id: target.clone(),
                        reason: MissingDepReason::Unknown(target),
                    };
                };
                match target_item.state {
                    ItemState::Landed => DepResolution::Satisfied {
                        canonical_id: target,
                    },
                    ItemState::Quarantined(r) if r.is_cancellation() => DepResolution::Missing {
                        canonical_id: target.clone(),
                        reason: MissingDepReason::Cancelled(target),
                    },
                    ItemState::Quarantined(_) => DepResolution::Pending {
                        canonical_id: target.clone(),
                        blocker: DepBlocker::QuarantinedFailure(target),
                    },
                    ItemState::Queued | ItemState::Testing => {
                        if let Some(sid) = self_id {
                            if self.reaches_item(&target, sid) {
                                return DepResolution::Cycle {
                                    canonical_id: target,
                                };
                            }
                        } else if self.has_after_cycle(&target) {
                            return DepResolution::Cycle {
                                canonical_id: target,
                            };
                        }
                        if let Some(anc_issue) =
                            self.transitive_blocker(&target, quarantined_in_bisect)
                        {
                            return anc_issue;
                        }
                        DepResolution::Pending {
                            canonical_id: target,
                            blocker: DepBlocker::UpstreamInFlight,
                        }
                    }
                }
            }
        }
    }

    fn reaches_item(&self, start: &str, goal: &str) -> bool {
        let mut stack = vec![start];
        let mut seen = HashSet::new();
        while let Some(cur) = stack.pop() {
            if cur == goal {
                return true;
            }
            if !seen.insert(cur) {
                continue;
            }
            let Some(item) = self.by_id.get(cur) else {
                continue;
            };
            for dep in &item.after {
                if let TargetHop::Canonical(next) = self.hop_target(dep) {
                    stack.push(next);
                }
            }
        }
        false
    }

    /// Inspect transitive `--after` ancestors of `start` for terminal cancellations (highest
    /// precedence, since the chain can never land), active quarantined failures, or missing IDs.
    fn transitive_blocker(
        &self,
        start: &str,
        quarantined_in_bisect: Option<&HashSet<String>>,
    ) -> Option<DepResolution> {
        let mut stack = vec![start];
        let mut seen: HashSet<&str> = HashSet::new();
        let mut first_hold: Option<DepResolution> = None;

        while let Some(cur) = stack.pop() {
            if !seen.insert(cur) {
                continue;
            }
            let Some(item) = self.by_id.get(cur) else {
                continue;
            };
            for dep in &item.after {
                match self.hop_target(dep) {
                    TargetHop::LandedLease(_) | TargetHop::PendingLease(_) => continue,
                    TargetHop::Cycle(cyc_id) => {
                        let cyc_id = String::from(cyc_id);
                        if let Some(cit) = self.by_id.get(cyc_id.as_str()) {
                            if matches!(cit.state, ItemState::Quarantined(r) if r.is_cancellation())
                            {
                                return Some(DepResolution::Missing {
                                    canonical_id: cyc_id.clone(),
                                    reason: MissingDepReason::Cancelled(cyc_id),
                                });
                            }
                        }
                        first_hold.get_or_insert(DepResolution::Cycle {
                            canonical_id: cyc_id,
                        });
                    }
                    TargetHop::Canonical(resolved) => {
                        if quarantined_in_bisect.is_some_and(|q| q.contains(resolved)) {
                            first_hold.get_or_insert(DepResolution::Pending {
                                canonical_id: resolved.into(),
                                blocker: DepBlocker::QuarantinedFailure(resolved.into()),
                            });
                            continue;
                        }
                        match self.by_id.get(resolved) {
                            None => {
                                first_hold.get_or_insert(DepResolution::Missing {
                                    canonical_id: resolved.into(),
                                    reason: MissingDepReason::Unknown(resolved.into()),
                                });
                            }
                            Some(anc) => match anc.state {
                                ItemState::Landed => {}
                                ItemState::Quarantined(r) if r.is_cancellation() => {
                                    return Some(DepResolution::Missing {
                                        canonical_id: resolved.into(),
                                        reason: MissingDepReason::Cancelled(resolved.into()),
                                    });
                                }
                                ItemState::Quarantined(_) => {
                                    first_hold.get_or_insert(DepResolution::Pending {
                                        canonical_id: resolved.into(),
                                        blocker: DepBlocker::QuarantinedFailure(resolved.into()),
                                    });
                                }
                                ItemState::Queued | ItemState::Testing => {
                                    stack.push(resolved);
                                }
                            },
                        }
                    }
                }
            }
        }
        first_hold
    }

    /// Evaluate all `after` dependencies of `item` in deterministic precedence order:
    /// `Missing(Cancelled)` > `Cycle` > `Pending(QuarantinedFailure)` / `Missing(Unknown)` >
    /// `Pending(PendingLease / UpstreamInFlight)` > `Satisfied`.
    pub fn evaluate_item(
        &self,
        item: &QueueItem,
        admitted: &HashSet<&str>,
        quarantined_in_bisect: Option<&HashSet<String>>,
    ) -> DepResolution {
        if self.has_after_cycle(&item.id) {
            // Check if a cancelled ancestor is also present (cancelled wins over failure/hold,
            // while pure cycles report Cycle).
            for dep in &item.after {
                let res = self.resolve_dep(
                    Some(item.id.as_str()),
                    dep,
                    admitted,
                    quarantined_in_bisect,
                );
                if matches!(
                    res,
                    DepResolution::Missing {
                        reason: MissingDepReason::Cancelled(_),
                        ..
                    }
                ) {
                    return res;
                }
            }
            return DepResolution::Cycle {
                canonical_id: item.id.clone(),
            };
        }

        let mut cycle_opt: Option<DepResolution> = None;
        let mut hold_opt: Option<DepResolution> = None;
        let mut pending_opt: Option<DepResolution> = None;

        for dep in &item.after {
            let res =
                self.resolve_dep(Some(item.id.as_str()), dep, admitted, quarantined_in_bisect);
            match res {
                DepResolution::Satisfied { .. } => {}
                DepResolution::Missing {
                    reason: MissingDepReason::Cancelled(_),
                    ..
                } => return res,
                DepResolution::Cycle { .. } => {
                    cycle_opt.get_or_insert(res);
                }
                DepResolution::Pending {
                    blocker: DepBlocker::QuarantinedFailure(_),
                    ..
                }
                | DepResolution::Missing {
                    reason: MissingDepReason::Unknown(_),
                    ..
                } => {
                    hold_opt.get_or_insert(res);
                }
                DepResolution::Pending { .. } => {
                    pending_opt.get_or_insert(res);
                }
            }
        }

        cycle_opt
            .or(hold_opt)
            .or(pending_opt)
            .unwrap_or_else(|| DepResolution::Satisfied {
                canonical_id: item.id.clone(),
            })
    }

    pub fn landed_set(&self, quarantined_in_bisect: Option<&HashSet<String>>) -> HashSet<&'a str> {
        self.by_id
            .values()
            .filter(|i| {
                matches!(i.state, ItemState::Landed)
                    && !quarantined_in_bisect.is_some_and(|q| q.contains(&i.id))
            })
            .map(|i| i.id.as_str())
            .collect()
    }
}

/// Resolve a dependency token (`after` entry) through `LeaseDepContext` and `QueueItem::replacement_id`
/// chains (`v1 -> v2 -> ... -> current`), stopping safely on cycles or missing targets.
pub fn resolve_dep_id(
    dep: &str,
    items: &[QueueItem],
    leases: &LeaseDepContext,
) -> String {
    DepResolver::new(items, leases).canonical_token(dep)
}

/// Canonical check used by `drain` before verifying a sub-batch: returns `true` iff every `after`
/// dependency of every item in `sub` resolves to [`DepResolution::Satisfied`] (landed, resolved
/// through a landed lease or replacement/tombstone chain, or earlier in `sub`) and none was
/// quarantined in this bisect. Uses the exact same [`DepResolver`] as `select_batch_with_impact`.
pub fn batch_deps_respected(
    sub: &[QueueItem],
    all_items: &[QueueItem],
    leases: &LeaseDepContext,
    quarantined_in_bisect: &HashSet<String>,
) -> bool {
    let resolver = DepResolver::new(all_items, leases);
    let mut admitted = resolver.landed_set(Some(quarantined_in_bisect));
    for item in sub {
        if !resolver
            .evaluate_item(item, &admitted, Some(quarantined_in_bisect))
            .is_satisfied()
        {
            return false;
        }
        admitted.insert(item.id.as_str());
    }
    true
}

/// Select the next deterministic priority + topological batch from `items`.
pub fn select_batch(items: &[QueueItem], max_batch: usize) -> SchedulePlan {
    select_batch_with_leases(items, max_batch, &LeaseDepContext::default())
}

/// Select the next deterministic priority + topological batch while resolving named lease deps.
pub fn select_batch_with_leases(
    items: &[QueueItem],
    max_batch: usize,
    leases: &LeaseDepContext,
) -> SchedulePlan {
    select_batch_with_impact(
        items,
        max_batch,
        leases,
        &HashMap::new(),
        &ImpactSchedulePolicy::default(),
        0,
    )
}

/// Select the next batch using precomputed dependency-graph impacts while strictly preserving
/// `Priority`, `--after` topological order, and `StackOwnership.tla` hold/cancel invariants.
///
/// When `impacts` is empty, behaves identically to deterministic priority + FIFO scheduling.
pub fn select_batch_with_impact(
    items: &[QueueItem],
    max_batch: usize,
    leases: &LeaseDepContext,
    impacts: &HashMap<String, ItemImpact>,
    policy: &ImpactSchedulePolicy,
    now_secs: u64,
) -> SchedulePlan {
    let limit = max_batch.max(1);
    let prep = prepare_schedule(items, leases);

    let mut batch = if impacts.is_empty() {
        admit_fifo_batch(&prep, limit)
    } else {
        admit_impact_batch(&prep, limit, impacts, policy, now_secs)
    };

    // Gate commands receive one family/model pair. A prefix preserves dependency order.
    if let Some(first) = batch.first() {
        let items = prep.resolver.by_id();
        let seed = items[first.as_str()];
        if let Some(end) = batch.iter().position(|id| {
            let item = items[id.as_str()];
            item.author_family != seed.author_family || item.author_model != seed.author_model
        }) {
            batch.truncate(end);
        }
    }

    SchedulePlan {
        batch,
        ready_count: prep.ready_count,
        blocked: prep.blocked,
        dep_cancelled: prep.dep_cancelled,
        dep_cycles: prep.dep_cycles,
    }
}

struct PreparedSchedule<'a> {
    resolver: DepResolver<'a>,
    landed: HashSet<&'a str>,
    queued: Vec<&'a QueueItem>,
    held: HashSet<&'a str>,
    ready_count: usize,
    blocked: Vec<(String, String)>,
    dep_cancelled: Vec<(String, String)>,
    dep_cycles: Vec<String>,
}

fn prepare_schedule<'a>(items: &'a [QueueItem], leases: &LeaseDepContext) -> PreparedSchedule<'a> {
    let resolver = DepResolver::new(items, leases);
    let landed = resolver.landed_set(None);
    let mut queued: Vec<&QueueItem> = items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Queued))
        .collect();

    // Sort deterministically: highest priority first, then earliest submitted_at, then id.
    queued.sort_by(|a, b| {
        b.priority
            .cmp(&a.priority)
            .then_with(|| a.submitted_at.cmp(&b.submitted_at))
            .then_with(|| a.id.cmp(&b.id))
    });

    // 1. Classify queued items held behind quarantined/missing/cancelled ancestors or cycles
    //    using the unified `DepResolver`.
    let mut blocked = Vec::new();
    let mut dep_cancelled = Vec::new();
    let mut dep_cycles = Vec::new();
    let mut held: HashSet<&str> = HashSet::new();

    for item in &queued {
        match resolver.evaluate_item(item, &landed, None) {
            DepResolution::Missing {
                reason: MissingDepReason::Cancelled(anc),
                ..
            } => {
                dep_cancelled.push((item.id.clone(), anc));
                held.insert(item.id.as_str());
            }
            DepResolution::Cycle { .. } => {
                dep_cycles.push(item.id.clone());
                held.insert(item.id.as_str());
            }
            DepResolution::Pending {
                blocker: DepBlocker::QuarantinedFailure(anc),
                ..
            } => {
                blocked.push((item.id.clone(), anc));
                held.insert(item.id.as_str());
            }
            DepResolution::Missing {
                reason: MissingDepReason::Unknown(missing_id),
                ..
            } => {
                // Park dangling/missing dependency IDs in `blocked` instead of spinning
                // `admit -> drain Deferred -> verify_calls=0 -> requeue`.
                blocked.push((item.id.clone(), missing_id));
                held.insert(item.id.as_str());
            }
            DepResolution::Satisfied { .. } | DepResolution::Pending { .. } => {}
        }
    }

    // 2. Compute how many non-held queued items are runnable via `DepResolution::Satisfied`.
    let mut runnable: HashSet<&str> = landed.clone();
    loop {
        let mut added = false;
        for item in &queued {
            let id = item.id.as_str();
            if held.contains(id) || runnable.contains(id) {
                continue;
            }
            if resolver.evaluate_item(item, &runnable, None).is_satisfied() {
                runnable.insert(id);
                added = true;
            }
        }
        if !added {
            break;
        }
    }
    let ready_count = runnable.len().saturating_sub(landed.len());

    PreparedSchedule {
        resolver,
        landed,
        queued,
        held,
        ready_count,
        blocked,
        dep_cancelled,
        dep_cycles,
    }
}

fn deps_ready(
    item: &QueueItem,
    resolver: &DepResolver<'_>,
    admitted: &HashSet<&str>,
) -> bool {
    resolver.evaluate_item(item, admitted, None).is_satisfied()
}

fn admit_fifo_batch(prep: &PreparedSchedule<'_>, limit: usize) -> Vec<String> {
    let mut batch: Vec<String> = Vec::new();
    let mut admitted: HashSet<&str> = prep.landed.clone();
    let mut progress = true;

    while batch.len() < limit && progress {
        progress = false;
        for item in &prep.queued {
            let id = item.id.as_str();
            if prep.held.contains(id) || admitted.contains(id) {
                continue;
            }
            if deps_ready(item, &prep.resolver, &admitted) {
                batch.push(item.id.clone());
                admitted.insert(id);
                progress = true;
                break; // Re-scan from highest priority now that `id` is admitted!
            }
        }
    }
    batch
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SeedTier {
    Overdue = 0,
    FastScoped = 1,
    HeavyScoped = 2,
    BarrierOrUnknown = 3,
}

fn is_fast_lane_impact(imp: &ItemImpact, policy: &ImpactSchedulePolicy) -> bool {
    imp.mode == ImpactMode::Scoped
        && (imp.fast_lane
            || (policy.fast_lane_max_targets > 0
                && imp.verify.len() <= policy.fast_lane_max_targets))
}

fn classify_seed_tier(
    item: &QueueItem,
    impact: Option<&ItemImpact>,
    policy: &ImpactSchedulePolicy,
    now_secs: u64,
) -> SeedTier {
    if policy.max_defer_secs > 0 && now_secs.saturating_sub(item.submitted_at) >= policy.max_defer_secs
    {
        return SeedTier::Overdue;
    }
    match impact {
        Some(imp) if imp.mode == ImpactMode::Scoped => {
            if is_fast_lane_impact(imp, policy) {
                SeedTier::FastScoped
            } else {
                SeedTier::HeavyScoped
            }
        }
        _ => SeedTier::BarrierOrUnknown,
    }
}

fn is_scoped_item(impact: Option<&ItemImpact>) -> bool {
    impact.is_some_and(|imp| imp.mode == ImpactMode::Scoped)
}

fn is_overdue(item: &QueueItem, policy: &ImpactSchedulePolicy, now_secs: u64) -> bool {
    policy.max_defer_secs > 0 && now_secs.saturating_sub(item.submitted_at) >= policy.max_defer_secs
}

type PackKey<'a> = (
    std::cmp::Reverse<crate::core::state::Priority>,
    usize,
    std::cmp::Reverse<usize>,
    u64,
    &'a str,
);

fn admit_impact_batch(
    prep: &PreparedSchedule<'_>,
    limit: usize,
    impacts: &HashMap<String, ItemImpact>,
    policy: &ImpactSchedulePolicy,
    now_secs: u64,
) -> Vec<String> {
    let mut admitted: HashSet<&str> = prep.landed.clone();
    let ready: Vec<&QueueItem> = prep
        .queued
        .iter()
        .copied()
        .filter(|it| {
            !prep.held.contains(it.id.as_str())
                && !admitted.contains(it.id.as_str())
                && deps_ready(it, &prep.resolver, &admitted)
        })
        .collect();

    let Some(seed) = ready
        .into_iter()
        .min_by_key(|it| {
            let imp = impacts.get(&it.id);
            let tier = classify_seed_tier(it, imp, policy, now_secs);
            let vlen = match tier {
                SeedTier::Overdue => 0,
                SeedTier::FastScoped | SeedTier::HeavyScoped => {
                    imp.map(|i| i.verify.len()).unwrap_or(usize::MAX)
                }
                SeedTier::BarrierOrUnknown => usize::MAX,
            };
            (
                std::cmp::Reverse(it.priority),
                tier as u8,
                vlen,
                it.submitted_at,
                it.id.as_str(),
            )
        })
    else {
        return Vec::new();
    };

    let mut chosen: Vec<&QueueItem> = vec![seed];
    admitted.insert(seed.id.as_str());

    let seed_imp = impacts.get(&seed.id);
    let batch_is_barrier = !is_scoped_item(seed_imp);
    let fast_lane_seed = seed_imp.is_some_and(|i| is_fast_lane_impact(i, policy));
    let mut batch_verify: HashSet<&str> = seed_imp
        .map(|i| i.verify.iter().map(String::as_str).collect())
        .unwrap_or_default();

    while chosen.len() < limit {
        let mut best: Option<(&QueueItem, PackKey<'_>)> = None;

        for item in &prep.queued {
            let id = item.id.as_str();
            if prep.held.contains(id) || admitted.contains(id) {
                continue;
            }
            if !deps_ready(item, &prep.resolver, &admitted) {
                continue;
            }
            let imp = impacts.get(&item.id);
            let scoped = is_scoped_item(imp);

            if batch_is_barrier {
                if scoped && !is_overdue(item, policy, now_secs) && item.priority <= seed.priority {
                    continue;
                }
                let key = (
                    std::cmp::Reverse(item.priority),
                    0usize,
                    std::cmp::Reverse(0usize),
                    item.submitted_at,
                    id,
                );
                if best.as_ref().is_none_or(|(_, bk)| key < *bk) {
                    best = Some((item, key));
                }
                continue;
            }

            let Some(c_imp) = imp.filter(|i| i.mode == ImpactMode::Scoped) else {
                continue;
            };

            let mut overlap = 0usize;
            for tgt in &c_imp.verify {
                if batch_verify.contains(tgt.as_str()) {
                    overlap += 1;
                }
            }
            let marginal_cost = c_imp.verify.len().saturating_sub(overlap);

            if fast_lane_seed
                && !c_imp.fast_lane
                && item.priority <= seed.priority
                && batch_verify.len().saturating_add(marginal_cost) > policy.fast_lane_max_targets
            {
                continue;
            }

            let key = (
                std::cmp::Reverse(item.priority),
                marginal_cost,
                std::cmp::Reverse(overlap),
                item.submitted_at,
                id,
            );
            if best.as_ref().is_none_or(|(_, bk)| key < *bk) {
                best = Some((item, key));
            }
        }

        let Some((next, _)) = best else {
            break;
        };
        chosen.push(next);
        admitted.insert(next.id.as_str());
        if let Some(imp) = impacts.get(&next.id) {
            for tgt in &imp.verify {
                batch_verify.insert(tgt.as_str());
            }
        }
    }

    topological_order_within_batch(&chosen, &prep.resolver, impacts)
}

fn edge_reaches(
    adj: &[Vec<usize>],
    start: usize,
    goal: usize,
    stack: &mut Vec<usize>,
    visited: &mut [bool],
) -> bool {
    stack.clear();
    stack.push(start);
    visited.fill(false);
    visited[start] = true;
    while let Some(cur) = stack.pop() {
        if cur == goal {
            return true;
        }
        if let Some(edges) = adj.get(cur) {
            for &next in edges {
                if let Some(mark) = visited.get_mut(next) {
                    if !*mark {
                        *mark = true;
                        stack.push(next);
                    }
                }
            }
        }
    }
    false
}

/// Canonical Kahn topological pass over `chosen` honoring hard `after` edges (resolved through
/// [`DepResolver`]) and soft upstream-before-downstream strict-superset `affected` edges while
/// preserving selection rank as the tie-breaker.
fn topological_order_within_batch(
    chosen: &[&QueueItem],
    resolver: &DepResolver<'_>,
    impacts: &HashMap<String, ItemImpact>,
) -> Vec<String> {
    let n = chosen.len();
    let idx_by_id: HashMap<&str, usize> = chosen
        .iter()
        .enumerate()
        .map(|(idx, it)| (it.id.as_str(), idx))
        .collect();
    let mut in_deg = vec![0usize; n];
    let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n];

    // Hard dependency edges (`after`) resolved through the unified `DepResolver`.
    for (u_idx, (item, degree)) in chosen.iter().zip(&mut in_deg).enumerate() {
        for dep in &item.after {
            let Some(&dep_idx) = idx_by_id.get(resolver.canonical_str(dep)) else {
                continue;
            };
            if let Some(edges) = adj.get_mut(dep_idx) {
                if dep_idx != u_idx && !edges.contains(&u_idx) {
                    edges.push(u_idx);
                    *degree += 1;
                }
            }
        }
    }

    // Soft build-graph edges: if scoped item `u`'s `affected` set is a strict superset of
    // scoped item `d`'s non-empty `affected` set and `d` does not reach `u`, order `u` before `d`.
    let aff_sets: Vec<Option<HashSet<&str>>> = chosen
        .iter()
        .map(|it| {
            impacts
                .get(&it.id)
                .filter(|imp| imp.mode == ImpactMode::Scoped && !imp.affected.is_empty())
                .map(|imp| imp.affected.iter().map(String::as_str).collect())
        })
        .collect();
    let mut stack = Vec::with_capacity(n);
    let mut visited = vec![false; n];
    for (u_idx, upstream) in aff_sets.iter().enumerate() {
        let Some(ua) = upstream else { continue };
        for (d_idx, (downstream, degree)) in aff_sets.iter().zip(&mut in_deg).enumerate() {
            let Some(da) = downstream else { continue };
            if ua.len() > da.len()
                && da.is_subset(ua)
                && adj.get(u_idx).is_some_and(|edges| !edges.contains(&d_idx))
                && !edge_reaches(&adj, d_idx, u_idx, &mut stack, &mut visited)
            {
                if let Some(edges) = adj.get_mut(u_idx) {
                    edges.push(d_idx);
                    *degree += 1;
                }
            }
        }
    }

    let mut out = Vec::with_capacity(n);
    while let Some((item, edges)) =
        chosen
            .iter()
            .zip(&adj)
            .zip(&mut in_deg)
            .find_map(|(entry, degree)| {
                if *degree != 0 {
                    return None;
                }
                // A node has at most n - 1 incoming edges. Reserve MAX for emitted nodes.
                *degree = usize::MAX;
                Some(entry)
            })
    {
        out.push(item.id.clone());
        for &child in edges {
            if let Some(degree) = in_deg.get_mut(child) {
                *degree = degree.saturating_sub(1);
            }
        }
    }
    out
}

/// Select a single `Queued` fast-lane candidate that can safely overtake an in-flight slow batch
/// (`in_flight_ids`), matching `formal/tla/FastLaneOvertake.tla::FastLanePick`:
/// 1. Candidate is `Queued` and not in `in_flight_ids`.
/// 2. Every `--after` / lease / replacement dependency resolves to [`DepResolution::Satisfied`]
///    against already-`Landed` items (`DepsLanded`, using the unified [`DepResolver`]).
/// 3. Candidate is `ImpactMode::Scoped` and strictly independent (`are_independent`: zero file
///    overlap AND zero Bazel affected-target overlap, neither side a barrier) of every item in
///    `in_flight_ids`.
pub fn select_fast_lane_overtake(
    items: &[QueueItem],
    in_flight_ids: &[String],
    leases: &LeaseDepContext,
    impacts: &HashMap<String, ItemImpact>,
    paths_by_item: &HashMap<String, Vec<String>>,
) -> Option<String> {
    if in_flight_ids.is_empty() {
        return None;
    }
    let resolver = DepResolver::new(items, leases);
    let landed = resolver.landed_set(None);
    let in_flight: HashSet<&str> = in_flight_ids.iter().map(String::as_str).collect();

    let mut candidates: Vec<&QueueItem> = items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Queued) && !in_flight.contains(i.id.as_str()))
        .filter(|i| resolver.evaluate_item(i, &landed, None).is_satisfied())
        .filter(|i| {
            let Some(c_imp) = impacts.get(&i.id) else {
                return false;
            };
            if c_imp.mode != ImpactMode::Scoped {
                return false;
            }
            let c_paths = paths_by_item.get(&i.id).map(Vec::as_slice).unwrap_or(&[]);
            in_flight_ids.iter().all(|mid| {
                let Some(m_imp) = impacts.get(mid) else {
                    return false;
                };
                let m_paths = paths_by_item.get(mid).map(Vec::as_slice).unwrap_or(&[]);
                are_independent(c_paths, c_imp, m_paths, m_imp)
            })
        })
        .collect();

    // Highest priority first, then smallest verify target count, then FIFO submission order.
    candidates.sort_by_key(|i| {
        let vc = impacts.get(&i.id).map(|imp| imp.verify.len()).unwrap_or(usize::MAX);
        (std::cmp::Reverse(i.priority), vc, i.submitted_at, i.id.as_str())
    });
    candidates.first().map(|i| i.id.clone())
}

/// Every not-yet-landed transitive dependent of `root` (excluding `root`), in BFS order.
/// Used for cascade cancel (`CancelFrom` in `formal/tla/StackOwnership.tla`).
pub fn unlanded_descendants(
    items: &[QueueItem],
    root: &str,
    leases: &LeaseDepContext,
) -> Vec<String> {
    let resolver = DepResolver::new(items, leases);
    let mut out: Vec<String> = Vec::new();
    let mut frontier: Vec<String> = vec![root.to_string()];
    let mut seen: HashSet<String> = HashSet::from([root.to_string()]);
    while let Some(cur) = frontier.pop() {
        let cur_lease = items
            .iter()
            .find(|x| x.id == cur)
            .and_then(|x| x.lease_id.clone());
        for it in items {
            if seen.contains(&it.id) || matches!(it.state, ItemState::Landed) {
                continue;
            }
            let depends = it.after.iter().any(|d| {
                resolver.canonical_token(d) == cur
                    || (!leases.lease_to_item.contains_key(d)
                        && cur_lease.as_deref() == Some(d.as_str()))
            });
            if depends {
                seen.insert(it.id.clone());
                out.push(it.id.clone());
                frontier.push(it.id.clone());
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::state::{Priority, QuarantineReason};

    fn mk(id: &str, prio: Priority, ts: u64, after: &[&str], state: ItemState) -> QueueItem {
        QueueItem {
            id: id.into(),
            slug: id.into(),
            sha: format!("sha-{id}"),
            branch: id.into(),
            ref_name: format!("refs/mq/queue/{id}"),
            priority: prio,
            after: after.iter().map(|s| (*s).to_string()).collect(),
            submitted_at: ts,
            state,
            landed_sha: None,
            finished_at: None,
            verify_secs: None,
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
    fn gate_batches_keep_one_author_family_and_model() {
        use crate::core::state::AuthorFamily::{Google, Openai};
        let mut items = [
            mk("a", Priority::Normal, 1, &[], ItemState::Queued),
            mk("b", Priority::Normal, 2, &["a"], ItemState::Queued),
            mk("c", Priority::Normal, 3, &["b"], ItemState::Queued),
        ];
        items[1].author_family = Some(Openai);
        assert_eq!(select_batch(&items, 3).batch, ["a"]);
        items[0].author_family = Some(Openai);
        items[2].author_family = Some(Google);
        assert_eq!(select_batch(&items, 3).batch, ["a", "b"]);
        items[0].author_model = Some("m1".into());
        assert_eq!(select_batch(&items, 3).batch, ["a"]);
    }

    #[test]
    fn priority_and_topo_order() {
        let items = vec![
            mk("a", Priority::Normal, 1, &[], ItemState::Queued),
            mk("b", Priority::High, 2, &["a"], ItemState::Queued),
            mk("c", Priority::High, 3, &[], ItemState::Queued),
        ];
        let plan = select_batch(&items, 4);
        assert_eq!(plan.batch, vec!["c", "a", "b"]);
        assert!(plan.blocked.is_empty());
        assert!(plan.dep_cycles.is_empty());
    }

    #[test]
    fn holds_children_of_failures_and_detects_cycles() {
        let items = vec![
            mk(
                "bad",
                Priority::Normal,
                1,
                &[],
                ItemState::Quarantined(QuarantineReason::GateFailed),
            ),
            mk("child", Priority::High, 2, &["bad"], ItemState::Queued),
            mk("cyc1", Priority::Normal, 3, &["cyc2"], ItemState::Queued),
            mk("cyc2", Priority::Normal, 4, &["cyc1"], ItemState::Queued),
            mk("good", Priority::Low, 5, &[], ItemState::Queued),
        ];
        let plan = select_batch(&items, 4);
        assert_eq!(plan.batch, vec!["good"]);
        assert_eq!(plan.blocked, vec![("child".to_string(), "bad".to_string())]);
        assert!(plan.dep_cancelled.is_empty());
        assert_eq!(plan.dep_cycles, vec!["cyc1", "cyc2"]);
    }

    #[test]
    fn named_lease_deps_hold_pending_and_batch_on_submit() {
        let mut c = mk("c-1111", Priority::High, 1, &["a", "b"], ItemState::Queued);
        c.lease_id = Some("c".into());
        let mut b = mk("b-2222", Priority::Normal, 2, &[], ItemState::Queued);
        b.lease_id = Some("b".into());

        let mut ctx = LeaseDepContext::default();
        ctx.pending_leases.insert("a".into());
        ctx.lease_to_item.insert("b".into(), "b-2222".into());
        ctx.lease_to_item.insert("c".into(), "c-1111".into());

        let plan1 = select_batch_with_leases(&[c.clone(), b.clone()], 4, &ctx);
        assert_eq!(plan1.batch, vec!["b-2222"]);
        assert!(
            plan1.blocked.is_empty(),
            "pending lease must not block-as-failed child"
        );
        assert!(plan1.dep_cycles.is_empty());

        let mut a = mk("a-3333", Priority::Normal, 3, &[], ItemState::Queued);
        a.lease_id = Some("a".into());
        ctx.pending_leases.remove("a");
        ctx.lease_to_item.insert("a".into(), "a-3333".into());

        let plan2 = select_batch_with_leases(&[c.clone(), b.clone(), a], 4, &ctx);
        assert_eq!(plan2.batch, vec!["b-2222", "a-3333", "c-1111"]);
        assert!(plan2.blocked.is_empty());

        let mut a_bad = mk(
            "a-3333",
            Priority::Normal,
            3,
            &[],
            ItemState::Quarantined(QuarantineReason::GateFailed),
        );
        a_bad.lease_id = Some("a".into());
        let plan3 = select_batch_with_leases(&[c, b, a_bad], 4, &ctx);
        assert_eq!(plan3.batch, vec!["b-2222"]);
        assert_eq!(
            plan3.blocked,
            vec![("c-1111".to_string(), "a-3333".to_string())]
        );
    }

    #[test]
    fn cancelled_ancestor_cascades_and_wins_over_failure() {
        let items = vec![
            mk(
                "gone",
                Priority::Normal,
                1,
                &[],
                ItemState::Quarantined(QuarantineReason::Cancelled),
            ),
            mk(
                "bad",
                Priority::Normal,
                2,
                &[],
                ItemState::Quarantined(QuarantineReason::GateFailed),
            ),
            mk("mid", Priority::Normal, 3, &["gone"], ItemState::Queued),
            mk("leaf", Priority::Normal, 4, &["mid", "bad"], ItemState::Queued),
            mk(
                "reaped",
                Priority::Normal,
                5,
                &[],
                ItemState::Quarantined(QuarantineReason::Abandoned),
            ),
            mk("orphan", Priority::Normal, 6, &["reaped"], ItemState::Queued),
        ];
        let plan = select_batch(&items, 4);
        assert!(plan.batch.is_empty());
        assert!(plan.blocked.is_empty());
        let mut dc = plan.dep_cancelled.clone();
        dc.sort();
        assert_eq!(
            dc,
            vec![
                ("leaf".to_string(), "gone".to_string()),
                ("mid".to_string(), "gone".to_string()),
                ("orphan".to_string(), "reaped".to_string()),
            ]
        );
    }

    #[test]
    fn unlanded_descendants_follow_ids_and_lease_names() {
        let mut a = mk(
            "a-1",
            Priority::Normal,
            1,
            &[],
            ItemState::Quarantined(QuarantineReason::GateFailed),
        );
        a.lease_id = Some("a".into());
        let b = mk("b-1", Priority::Normal, 2, &["a"], ItemState::Queued);
        let c = mk("c-1", Priority::Normal, 3, &["b-1"], ItemState::Queued);
        let done = mk("d-1", Priority::Normal, 4, &["a-1"], ItemState::Landed);
        let other = mk("e-1", Priority::Normal, 5, &[], ItemState::Queued);
        let items = vec![a, b, c, done, other];
        let mut ds = unlanded_descendants(&items, "a-1", &LeaseDepContext::default());
        ds.sort();
        assert_eq!(ds, vec!["b-1", "c-1"]);

        let mut ctx = LeaseDepContext::default();
        ctx.lease_to_item.insert("a".into(), "a-2".into());
        assert_eq!(
            unlanded_descendants(&items, "a-1", &ctx),
            Vec::<String>::new()
        );
    }

    #[test]
    fn adaptive_batch_narrows_to_one() {
        assert_eq!(adaptive_batch_size(4, true, 0), 4);
        assert_eq!(adaptive_batch_size(4, true, 1), 2);
        assert_eq!(adaptive_batch_size(4, true, 2), 1);
        assert_eq!(adaptive_batch_size(4, true, 99), 1);
        assert_eq!(adaptive_batch_size(4, false, 3), 4);
    }

    fn mk_scoped(verify: &[&str]) -> ItemImpact {
        ItemImpact {
            mode: ImpactMode::Scoped,
            verify: verify.iter().map(|s| (*s).to_string()).collect(),
            affected: verify.iter().map(|s| (*s).to_string()).collect(),
            ..ItemImpact::default()
        }
    }

    fn mk_barrier() -> ItemImpact {
        ItemImpact {
            mode: ImpactMode::Barrier,
            ..ItemImpact::default()
        }
    }

    #[test]
    fn impact_scheduler_promotes_fast_lane_over_barrier_and_heavy_scoped() {
        let items = vec![
            mk("barrier", Priority::Normal, 1, &[], ItemState::Queued),
            mk("site1", Priority::Normal, 2, &[], ItemState::Queued),
            mk("site2", Priority::Normal, 3, &[], ItemState::Queued),
            mk("core", Priority::Normal, 4, &[], ItemState::Queued),
        ];
        let heavy_targets: Vec<String> = (0..20).map(|i| format!("//core:t{i}")).collect();
        let impacts = HashMap::from([
            ("barrier".into(), mk_barrier()),
            ("site1".into(), mk_scoped(&["//site:smoke"])),
            ("site2".into(), mk_scoped(&["//site:smoke"])),
            (
                "core".into(),
                ItemImpact {
                    mode: ImpactMode::Scoped,
                    verify: heavy_targets.clone(),
                    affected: heavy_targets,
                    ..ItemImpact::default()
                },
            ),
        ]);
        let policy = ImpactSchedulePolicy::default();
        let p1 = select_batch_with_impact(
            &items,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            10,
        );
        assert_eq!(p1.batch, vec!["site1", "site2"]);
        assert_eq!(p1.ready_count, 4);

        let rem1: Vec<QueueItem> = items
            .iter()
            .cloned()
            .map(|mut it| {
                if p1.batch.contains(&it.id) {
                    it.state = ItemState::Landed;
                }
                it
            })
            .collect();
        let p2 = select_batch_with_impact(
            &rem1,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            10,
        );
        assert_eq!(p2.batch, vec!["core"]);

        let rem2: Vec<QueueItem> = rem1
            .into_iter()
            .map(|mut it| {
                if p2.batch.contains(&it.id) {
                    it.state = ItemState::Landed;
                }
                it
            })
            .collect();
        let p3 = select_batch_with_impact(
            &rem2,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            10,
        );
        assert_eq!(p3.batch, vec!["barrier"]);
    }

    #[test]
    fn impact_scheduler_affinity_packing_and_fast_lane_guard() {
        let items = vec![
            mk("a1", Priority::Normal, 1, &[], ItemState::Queued),
            mk("docs", Priority::Normal, 2, &[], ItemState::Queued),
            mk("a2", Priority::Normal, 3, &[], ItemState::Queued),
            mk("big", Priority::Normal, 4, &[], ItemState::Queued),
        ];
        let big_targets: Vec<String> = (0..18).map(|i| format!("//big:t{i}")).collect();
        let impacts = HashMap::from([
            ("a1".into(), mk_scoped(&["//site:smoke"])),
            ("docs".into(), mk_scoped(&["//docs:lint", "//docs:links"])),
            ("a2".into(), mk_scoped(&["//site:smoke"])),
            (
                "big".into(),
                ItemImpact {
                    mode: ImpactMode::Scoped,
                    verify: big_targets.clone(),
                    affected: big_targets,
                    ..ItemImpact::default()
                },
            ),
        ]);
        let policy = ImpactSchedulePolicy {
            fast_lane_max_targets: 4,
            max_defer_secs: 300,
        };
        let plan = select_batch_with_impact(
            &items,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            10,
        );
        assert_eq!(plan.batch, vec!["a1", "a2", "docs"]);
    }

    #[test]
    fn impact_scheduler_isolates_barriers_and_co_batches_them() {
        let items = vec![
            mk("b1", Priority::Normal, 1, &[], ItemState::Queued),
            mk("b2", Priority::Normal, 2, &[], ItemState::Queued),
            mk("f1", Priority::Normal, 3, &[], ItemState::Queued),
        ];
        let impacts = HashMap::from([
            ("b1".into(), mk_barrier()),
            ("b2".into(), mk_barrier()),
            ("f1".into(), mk_scoped(&["//site:smoke"])),
        ]);
        let policy = ImpactSchedulePolicy::default();
        let p1 = select_batch_with_impact(
            &items,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            10,
        );
        assert_eq!(p1.batch, vec!["f1"]);

        let rem: Vec<QueueItem> = items.into_iter().filter(|i| i.id != "f1").collect();
        let p2 = select_batch_with_impact(
            &rem,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            10,
        );
        assert_eq!(p2.batch, vec!["b1", "b2"]);
    }

    #[test]
    fn impact_scheduler_anti_starvation_promotes_overdue_barrier() {
        let items = vec![
            mk("old_barrier", Priority::Normal, 10, &[], ItemState::Queued),
            mk("fresh_fast", Priority::Normal, 305, &[], ItemState::Queued),
        ];
        let impacts = HashMap::from([
            ("old_barrier".into(), mk_barrier()),
            ("fresh_fast".into(), mk_scoped(&["//site:smoke"])),
        ]);
        let policy = ImpactSchedulePolicy {
            fast_lane_max_targets: 16,
            max_defer_secs: 300,
        };
        let before = select_batch_with_impact(
            &items,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            309,
        );
        assert_eq!(before.batch, vec!["fresh_fast"]);

        let overdue = select_batch_with_impact(
            &items,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            310,
        );
        assert_eq!(overdue.batch, vec!["old_barrier"]);
    }

    #[test]
    fn impact_scheduler_respects_priority_and_after_deps() {
        let items = vec![
            mk("low_fast", Priority::Low, 1, &[], ItemState::Queued),
            mk("hi_barrier", Priority::High, 2, &[], ItemState::Queued),
            mk(
                "normal_parent",
                Priority::Normal,
                3,
                &[],
                ItemState::Queued,
            ),
            mk(
                "normal_child",
                Priority::Normal,
                4,
                &["normal_parent"],
                ItemState::Queued,
            ),
        ];
        let impacts = HashMap::from([
            ("low_fast".into(), mk_scoped(&["//site:smoke"])),
            ("hi_barrier".into(), mk_barrier()),
            ("normal_parent".into(), mk_scoped(&["//a:t", "//b:t"])),
            ("normal_child".into(), mk_scoped(&["//a:t"])),
        ]);
        let policy = ImpactSchedulePolicy::default();
        let p1 = select_batch_with_impact(
            &items,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            10,
        );
        assert_eq!(p1.batch, vec!["hi_barrier"]);

        let rem: Vec<QueueItem> = items
            .into_iter()
            .filter(|i| i.id != "hi_barrier")
            .collect();
        let p2 = select_batch_with_impact(
            &rem,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            10,
        );
        assert_eq!(p2.batch, vec!["normal_parent", "normal_child", "low_fast"]);
    }

    #[test]
    fn impact_scheduler_orders_upstream_superset_before_downstream_without_after() {
        let items = vec![
            mk("downstream", Priority::Normal, 1, &[], ItemState::Queued),
            mk("upstream", Priority::Normal, 2, &[], ItemState::Queued),
        ];
        let impacts = HashMap::from([
            ("downstream".into(), mk_scoped(&["//win32:t"])),
            ("upstream".into(), mk_scoped(&["//common:t", "//win32:t"])),
        ]);
        let policy = ImpactSchedulePolicy::default();
        let plan = select_batch_with_impact(
            &items,
            4,
            &LeaseDepContext::default(),
            &impacts,
            &policy,
            10,
        );
        assert_eq!(plan.batch, vec!["upstream", "downstream"]);
    }

    #[test]
    fn reachability_resets_scratch_after_an_early_match() {
        let adj = vec![vec![1, 2], vec![], vec![]];
        let mut stack = Vec::with_capacity(adj.len());
        let mut visited = vec![false; adj.len()];
        assert!(edge_reaches(&adj, 0, 2, &mut stack, &mut visited));
        assert!(!edge_reaches(&adj, 2, 1, &mut stack, &mut visited));
        assert!(edge_reaches(&adj, 0, 1, &mut stack, &mut visited));
    }

    #[test]
    fn coalesce_decision_and_early_wakeup_behave_cleanly() {
        let solo = vec![mk("s1", Priority::Normal, 100, &[], ItemState::Queued)];
        let plan_solo = select_batch(&solo, 4);
        assert_eq!(
            decide_coalesce(true, false, 10, 4, &plan_solo, &solo, 103),
            CoalesceDecision::WaitSecs(7)
        );
        assert_eq!(
            decide_coalesce(false, false, 10, 4, &plan_solo, &solo, 103),
            CoalesceDecision::DispatchNow
        );
        assert_eq!(
            decide_coalesce(true, true, 10, 4, &plan_solo, &solo, 103),
            CoalesceDecision::DispatchNow
        );
        assert_eq!(
            decide_coalesce(true, false, 10, 1, &plan_solo, &solo, 103),
            CoalesceDecision::DispatchNow
        );
        assert_eq!(
            decide_coalesce(true, false, 10, 4, &plan_solo, &solo, 110),
            CoalesceDecision::DispatchNow
        );

        let high = vec![mk("h1", Priority::High, 100, &[], ItemState::Queued)];
        let plan_high = select_batch(&high, 4);
        assert_eq!(
            decide_coalesce(true, false, 10, 4, &plan_high, &high, 100),
            CoalesceDecision::DispatchNow
        );

        let two = vec![
            mk("s1", Priority::Normal, 100, &[], ItemState::Queued),
            mk("s2", Priority::Normal, 101, &[], ItemState::Queued),
        ];
        let leases = LeaseDepContext::default();
        assert!(!coalesce_should_wake_early(false, 4, &two, &leases));
        assert!(coalesce_should_wake_early(true, 4, &two, &leases));

        let four = vec![
            mk("s1", Priority::Normal, 100, &[], ItemState::Queued),
            mk("s2", Priority::Normal, 101, &[], ItemState::Queued),
            mk("s3", Priority::Normal, 102, &[], ItemState::Queued),
            mk("s4", Priority::Normal, 103, &[], ItemState::Queued),
        ];
        assert!(coalesce_should_wake_early(false, 4, &four, &leases));

        let with_high = vec![
            mk("s1", Priority::Normal, 100, &[], ItemState::Queued),
            mk("h1", Priority::Urgent, 102, &[], ItemState::Queued),
        ];
        assert!(coalesce_should_wake_early(false, 4, &with_high, &leases));
    }

    #[test]
    fn replacement_chain_and_tombstones_agree_across_scheduler_drain_and_overtakes() {
        // Multi-hop: parent-v1 (pruned tombstone in replacements) -> parent-v2 (legacy failure_summary)
        // -> parent-v3 (replaced_by) -> parent-v4.
        let mut ctx = LeaseDepContext::default();
        ctx.replacements.insert("parent-v1".into(), "parent-v2".into());

        let mut p2 = mk(
            "parent-v2",
            Priority::Normal,
            2,
            &[],
            ItemState::Quarantined(QuarantineReason::Cancelled),
        );
        p2.failure_summary = Some("replaced by parent-v3".into());
        let mut p3 = mk(
            "parent-v3",
            Priority::Normal,
            3,
            &[],
            ItemState::Quarantined(QuarantineReason::Cancelled),
        );
        p3.replaced_by = Some("parent-v4".into());
        let mut p4 = mk("parent-v4", Priority::Normal, 4, &[], ItemState::Queued);
        p4.lease_id = Some("parent-lease".into());
        let child = mk(
            "child",
            Priority::High,
            5,
            &["parent-v1", "parent-lease"],
            ItemState::Queued,
        );

        let items = vec![p2.clone(), p3.clone(), p4.clone(), child.clone()];
        let plan = select_batch_with_leases(&items, 4, &ctx);
        assert!(plan.dep_cancelled.is_empty());
        assert!(plan.blocked.is_empty());
        assert_eq!(plan.batch, vec!["parent-v4", "child"]);
        assert!(!batch_deps_respected(
            std::slice::from_ref(&child),
            &items,
            &ctx,
            &HashSet::new()
        ));
        assert!(batch_deps_respected(&[p4.clone(), child.clone()], &items, &ctx, &HashSet::new()));

        // Once parent-v4 lands, child is immediately runnable AND eligible for fast-lane overtake!
        p4.state = ItemState::Landed;
        let slow = mk("slow-other", Priority::Normal, 1, &[], ItemState::Testing);
        let items_landed = vec![slow.clone(), p2, p3, p4, child.clone()];
        let plan_landed = select_batch_with_leases(&items_landed, 4, &ctx);
        assert_eq!(plan_landed.batch, vec!["child"]);
        assert!(batch_deps_respected(
            std::slice::from_ref(&child),
            &items_landed,
            &ctx,
            &HashSet::new()
        ));

        let impacts = HashMap::from([
            ("slow-other".into(), mk_scoped(&["//core:slow"])),
            ("child".into(), mk_scoped(&["//site:smoke"])),
        ]);
        let paths = HashMap::from([
            ("slow-other".into(), vec!["core/a.rs".into()]),
            ("child".into(), vec!["site/index.html".into()]),
        ]);
        assert_eq!(
            select_fast_lane_overtake(
                &items_landed,
                &["slow-other".into()],
                &ctx,
                &impacts,
                &paths
            ),
            Some("child".into())
        );

        // Missing/unknown dangling ID parks cleanly in `blocked` (never admitted to batch,
        // agreeing with `batch_deps_respected == false` -> zero verify_calls=0 spin!).
        let dangling = mk(
            "dangling-child",
            Priority::Normal,
            6,
            &["never-existed-id"],
            ItemState::Queued,
        );
        let plan_missing = select_batch(std::slice::from_ref(&dangling), 4);
        assert!(plan_missing.batch.is_empty(), "must park missing dep, never admit");
        assert_eq!(
            plan_missing.blocked,
            vec![("dangling-child".into(), "never-existed-id".into())]
        );
        assert!(!batch_deps_respected(
            &[dangling],
            &[],
            &LeaseDepContext::default(),
            &HashSet::new()
        ));

        // Cycle safety: c1 <-> c2 replacement cycle terminates cleanly.
        let mut c1 = mk(
            "c1",
            Priority::Normal,
            1,
            &[],
            ItemState::Quarantined(QuarantineReason::Cancelled),
        );
        c1.replaced_by = Some("c2".into());
        let mut c2 = mk(
            "c2",
            Priority::Normal,
            2,
            &[],
            ItemState::Quarantined(QuarantineReason::Cancelled),
        );
        c2.replaced_by = Some("c1".into());
        let dependent = mk("dep", Priority::Normal, 3, &["c1"], ItemState::Queued);
        let plan_cycle = select_batch(&[c1, c2, dependent], 4);
        assert_eq!(plan_cycle.dep_cancelled, vec![("dep".into(), "c1".into())]);
        assert!(plan_cycle.batch.is_empty());
    }
}
