use std::collections::{HashMap, HashSet};

use crate::core::state::{ItemState, Priority, QueueItem};
use crate::core::impact::{ImpactMode, ItemImpact};

/// Result of inspecting the queue for the next runnable batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulePlan {
    /// Ordered batch of item IDs ready to apply and verify together.
    /// Every dependency of an item in `batch` is either already `Landed`
    /// or appears earlier in `batch`.
    pub batch: Vec<String>,
    /// Number of non-held `Queued` items currently runnable (not blocked on unsubmitted
    /// pending leases, quarantined failures, cancellations, or cycles).
    pub ready_count: usize,
    /// Queued items held behind an ancestor quarantined with an active (owned) failure:
    /// `(item, blocking ancestor)`. They stay `Queued` and are never batched
    /// (`formal/tla/StackOwnership.tla`: descendants hold, no DepFailed).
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

/// Resolution context mapping workspace/lease names and replaced item IDs in `after`
/// to live queue items or lease states.
#[derive(Debug, Clone, Default)]
pub struct LeaseDepContext {
    /// Active or Claimable leases that have not yet submitted an item: dependents stay Queued.
    pub pending_leases: HashSet<String>,
    /// Leases that have already landed on target: dependencies are immediately satisfied.
    pub landed_leases: HashSet<String>,
    /// Mapping from lease name -> latest submitted `QueueItem.id`.
    pub lease_to_item: HashMap<String, String>,
    /// Mapping from superseded/replaced `QueueItem.id` -> terminal replacement `QueueItem.id`.
    pub replaced_to_item: HashMap<String, String>,
}

impl LeaseDepContext {
    /// Resolve a dependency entry (`after` token) through lease names and `--replaces` chains
    /// to a canonical `QueueItem.id`, returning the original string when no mapping applies.
    pub fn resolve_id<'a>(&'a self, dep: &'a str) -> &'a str {
        let mut cur = self.lease_to_item.get(dep).map(String::as_str).unwrap_or(dep);
        for _ in 0..16 {
            match self.replaced_to_item.get(cur) {
                Some(next) if next.as_str() != cur => cur = next.as_str(),
                _ => break,
            }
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

/// Build the canonical dependency resolution context used by BOTH the scheduler and `drain`'s
/// `batch_deps_respected` guard:
/// 1. Starts from live worktree lease state (`leases`).
/// 2. Supplements `lease_to_item` from `item.lease_id` so already-reaped landed leases still
///    resolve to their landed `QueueItem.id`.
/// 3. Extracts `"replaced by <new_id>"` replacement chains from cancelled items so `--after`
///    references to replaced item IDs resolve to their replacement item.
pub fn build_effective_dep_context(
    items: &[QueueItem],
    leases: &LeaseDepContext,
) -> LeaseDepContext {
    let mut effective_ctx = leases.clone();
    let mut best_by_lease: HashMap<&str, (u64, &str)> = HashMap::new();
    for item in items {
        if let Some(ref lid) = item.lease_id {
            if !effective_ctx.lease_to_item.contains_key(lid)
                && !effective_ctx.pending_leases.contains(lid)
                && !effective_ctx.landed_leases.contains(lid)
            {
                let entry = best_by_lease
                    .entry(lid.as_str())
                    .or_insert((item.submitted_at, item.id.as_str()));
                if item.submitted_at >= entry.0 {
                    *entry = (item.submitted_at, item.id.as_str());
                }
            }
        }
    }
    for (lid, (_, item_id)) in best_by_lease {
        effective_ctx
            .lease_to_item
            .insert(lid.to_string(), item_id.to_string());
    }

    // Extract replacement edges (`replaced by <new_id>`) from cancelled items.
    let mut direct_replaced: HashMap<&str, &str> = HashMap::new();
    for item in items {
        if matches!(item.state, ItemState::Quarantined(r) if r.is_cancellation()) {
            if let Some(summary) = item.failure_summary.as_deref() {
                if let Some(rest) = summary.strip_prefix("replaced by ") {
                    let target = rest.trim();
                    if !target.is_empty() && target != item.id {
                        direct_replaced.insert(item.id.as_str(), target);
                    }
                }
            }
        }
    }
    for (&old_id, &first_next) in &direct_replaced {
        let mut cur = first_next;
        let mut seen: HashSet<&str> = HashSet::from([old_id]);
        while seen.insert(cur) {
            match direct_replaced.get(cur) {
                Some(&nxt) => cur = nxt,
                None => break,
            }
        }
        effective_ctx
            .replaced_to_item
            .insert(old_id.to_string(), cur.to_string());
    }

    effective_ctx
}

/// Canonical single-dependency check shared by `deps_ready` (scheduler) and `batch_deps_respected`
/// (drain/bisect) so the scheduler can never select an item that `drain` immediately defers.
fn is_dep_satisfied(
    dep: &str,
    by_id: &HashMap<&str, &QueueItem>,
    ctx: &LeaseDepContext,
    admitted: &HashSet<&str>,
    quarantined_in_bisect: Option<&HashSet<String>>,
) -> bool {
    if ctx.is_landed(dep) {
        return true;
    }
    if ctx.is_pending(dep) {
        // Unsubmitted active/claimable lease: hold in Queued without failing.
        return false;
    }
    let resolved = ctx.resolve_id(dep);
    if quarantined_in_bisect.is_some_and(|q| q.contains(resolved)) {
        return false;
    }
    if admitted.contains(resolved) {
        true
    } else {
        // Historical/pruned/already-superseded ID no longer present in `state.items`.
        !by_id.contains_key(resolved)
    }
}

/// Canonical check used by `drain` before verifying a sub-batch: returns `true` iff every `after`
/// dependency of every item in `sub` is satisfied (landed, resolved through a landed lease or
/// replacement chain, pruned/historical, or earlier in `sub`) and none was quarantined in this
/// bisect. Uses the exact same `build_effective_dep_context` + `is_dep_satisfied` rules as
/// `select_batch_with_impact`.
pub fn batch_deps_respected(
    sub: &[QueueItem],
    all_items: &[QueueItem],
    leases: &LeaseDepContext,
    quarantined_in_bisect: &HashSet<String>,
) -> bool {
    let by_id: HashMap<&str, &QueueItem> = all_items.iter().map(|i| (i.id.as_str(), i)).collect();
    let effective_ctx = build_effective_dep_context(all_items, leases);
    let mut admitted: HashSet<&str> = all_items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Landed) && !quarantined_in_bisect.contains(&i.id))
        .map(|i| i.id.as_str())
        .collect();

    for item in sub {
        for dep in &item.after {
            if !is_dep_satisfied(dep, &by_id, &effective_ctx, &admitted, Some(quarantined_in_bisect))
            {
                return false;
            }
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

    let batch = if impacts.is_empty() {
        admit_fifo_batch(&prep, limit)
    } else {
        admit_impact_batch(&prep, limit, impacts, policy, now_secs)
    };

    SchedulePlan {
        batch,
        ready_count: prep.ready_count,
        blocked: prep.blocked,
        dep_cancelled: prep.dep_cancelled,
        dep_cycles: prep.dep_cycles,
    }
}

struct PreparedSchedule<'a> {
    by_id: HashMap<&'a str, &'a QueueItem>,
    effective_ctx: LeaseDepContext,
    landed: HashSet<&'a str>,
    queued: Vec<&'a QueueItem>,
    held: HashSet<&'a str>,
    ready_count: usize,
    blocked: Vec<(String, String)>,
    dep_cancelled: Vec<(String, String)>,
    dep_cycles: Vec<String>,
}

fn prepare_schedule<'a>(items: &'a [QueueItem], leases: &LeaseDepContext) -> PreparedSchedule<'a> {
    let by_id: HashMap<&str, &QueueItem> = items.iter().map(|i| (i.id.as_str(), i)).collect();
    let effective_ctx = build_effective_dep_context(items, leases);

    let mut landed: HashSet<&str> = HashSet::new();
    let mut quarantined: HashMap<&str, bool> = HashMap::new(); // id -> is_cancellation
    let mut queued: Vec<&QueueItem> = Vec::new();

    for item in items {
        match item.state {
            ItemState::Landed => {
                landed.insert(item.id.as_str());
            }
            ItemState::Quarantined(r) => {
                quarantined.insert(item.id.as_str(), r.is_cancellation());
            }
            ItemState::Queued => queued.push(item),
            ItemState::Testing => {}
        }
    }

    // Sort deterministically: highest priority first, then earliest submitted_at, then id.
    queued.sort_by(|a, b| {
        b.priority
            .cmp(&a.priority)
            .then_with(|| a.submitted_at.cmp(&b.submitted_at))
            .then_with(|| a.id.cmp(&b.id))
    });

    // 1. Classify queued items held behind quarantined ancestors, and dependency cycles.
    let mut blocked = Vec::new();
    let mut dep_cancelled = Vec::new();
    let mut dep_cycles = Vec::new();
    let mut held: HashSet<&str> = HashSet::new();

    for item in &queued {
        match quarantined_ancestor(item.id.as_str(), &by_id, &quarantined, &effective_ctx) {
            Some((anc, true)) => {
                dep_cancelled.push((item.id.clone(), anc.to_string()));
                held.insert(item.id.as_str());
                continue;
            }
            Some((anc, false)) => {
                blocked.push((item.id.clone(), anc.to_string()));
                held.insert(item.id.as_str());
                continue;
            }
            None => {}
        }
        if has_cycle(item.id.as_str(), &by_id, &effective_ctx, &mut HashSet::new()) {
            dep_cycles.push(item.id.clone());
            held.insert(item.id.as_str());
        }
    }

    // Compute how many non-held queued items are runnable without waiting on pending leases.
    let mut runnable: HashSet<&str> = landed.clone();
    loop {
        let mut added = false;
        for item in &queued {
            let id = item.id.as_str();
            if held.contains(id) || runnable.contains(id) {
                continue;
            }
            if deps_ready(item, &by_id, &effective_ctx, &runnable) {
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
        by_id,
        effective_ctx,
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
    by_id: &HashMap<&str, &QueueItem>,
    ctx: &LeaseDepContext,
    admitted: &HashSet<&str>,
) -> bool {
    item.after
        .iter()
        .all(|dep| is_dep_satisfied(dep, by_id, ctx, admitted, None))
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
            if deps_ready(item, &prep.by_id, &prep.effective_ctx, &admitted) {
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
            if policy.fast_lane_max_targets > 0 && imp.verify.len() <= policy.fast_lane_max_targets
            {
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
                && deps_ready(it, &prep.by_id, &prep.effective_ctx, &admitted)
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
    let fast_lane_seed = policy.fast_lane_max_targets > 0
        && seed_imp.is_some_and(|i| {
            i.mode == ImpactMode::Scoped && i.verify.len() <= policy.fast_lane_max_targets
        });
    let mut batch_verify: HashSet<&str> = seed_imp
        .map(|i| i.verify.iter().map(String::as_str).collect())
        .unwrap_or_default();

    type PackKey<'a> = (
        std::cmp::Reverse<crate::core::state::Priority>,
        usize,
        std::cmp::Reverse<usize>,
        u64,
        &'a str,
    );

    while chosen.len() < limit {
        let mut best: Option<(&QueueItem, PackKey<'_>)> = None;

        for item in &prep.queued {
            let id = item.id.as_str();
            if prep.held.contains(id) || admitted.contains(id) {
                continue;
            }
            if !deps_ready(item, &prep.by_id, &prep.effective_ctx, &admitted) {
                continue;
            }
            let imp = impacts.get(&item.id);
            let scoped = is_scoped_item(imp);

            if batch_is_barrier {
                // Barrier batch: co-batch other Barrier/unknown or overdue items; keep
                // non-overdue Scoped commits out so they don't pay barrier bisect cost.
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

            // Scoped batch: never pull a Barrier/unknown item into a Scoped batch.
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

            // Protect the fast lane from non-priority-override candidates pushing union > threshold.
            if fast_lane_seed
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

    topological_order_within_batch(&chosen, &prep.effective_ctx, impacts)
}

fn edge_reaches(adj: &[Vec<usize>], start: usize, goal: usize) -> bool {
    let mut stack = vec![start];
    let mut visited = vec![false; adj.len()];
    visited[start] = true;
    while let Some(cur) = stack.pop() {
        if cur == goal {
            return true;
        }
        for &nxt in &adj[cur] {
            if !visited[nxt] {
                visited[nxt] = true;
                stack.push(nxt);
            }
        }
    }
    false
}

/// Canonical Kahn topological pass over `chosen` honoring hard `after` edges and soft
/// upstream-before-downstream strict-superset `affected` edges while preserving selection rank as
/// the tie-breaker.
fn topological_order_within_batch(
    chosen: &[&QueueItem],
    ctx: &LeaseDepContext,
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

    // Hard dependency edges (`after`).
    for (u_idx, item) in chosen.iter().enumerate() {
        for dep in &item.after {
            let resolved = ctx.resolve_id(dep);
            if let Some(&dep_idx) = idx_by_id.get(resolved) {
                if dep_idx != u_idx && !adj[dep_idx].contains(&u_idx) {
                    adj[dep_idx].push(u_idx);
                    in_deg[u_idx] += 1;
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
    for u_idx in 0..n {
        let Some(ref ua) = aff_sets[u_idx] else {
            continue;
        };
        for d_idx in 0..n {
            if u_idx == d_idx {
                continue;
            }
            let Some(ref da) = aff_sets[d_idx] else {
                continue;
            };
            if ua.len() > da.len()
                && da.iter().all(|t| ua.contains(t))
                && !adj[u_idx].contains(&d_idx)
                && !edge_reaches(&adj, d_idx, u_idx)
            {
                adj[u_idx].push(d_idx);
                in_deg[d_idx] += 1;
            }
        }
    }

    let mut emitted = vec![false; n];
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        let Some(next) = (0..n).find(|&i| !emitted[i] && in_deg[i] == 0) else {
            break;
        };
        emitted[next] = true;
        out.push(chosen[next].id.clone());
        for &child in &adj[next] {
            in_deg[child] = in_deg[child].saturating_sub(1);
        }
    }
    out
}

/// Nearest quarantined ancestor of `id` reachable through `after` edges, with whether it is a
/// cancellation (`Cancelled`/`Abandoned`). A cancelled ancestor anywhere wins over an active
/// failure, since the item can then never land.
fn quarantined_ancestor<'a>(
    id: &'a str,
    by_id: &HashMap<&'a str, &'a QueueItem>,
    quarantined: &HashMap<&'a str, bool>,
    leases: &'a LeaseDepContext,
) -> Option<(&'a str, bool)> {
    let mut stack: Vec<&'a str> = vec![id];
    let mut seen: HashSet<&'a str> = HashSet::new();
    let mut found: Option<(&'a str, bool)> = None;
    while let Some(cur) = stack.pop() {
        if !seen.insert(cur) {
            continue;
        }
        let Some(item) = by_id.get(cur) else { continue };
        for dep in &item.after {
            if leases.is_landed(dep) || leases.is_pending(dep) {
                continue;
            }
            let resolved = leases.resolve_id(dep);
            if let Some(&cancelled) = quarantined.get(resolved) {
                if cancelled {
                    return Some((resolved, true));
                }
                found.get_or_insert((resolved, false));
                continue;
            }
            stack.push(resolved);
        }
    }
    found
}

/// Every not-yet-landed transitive dependent of `root` (excluding `root`), in BFS order.
/// Used for cascade cancel (`CancelFrom` in `formal/tla/StackOwnership.tla`).
pub fn unlanded_descendants(items: &[QueueItem], root: &str, leases: &LeaseDepContext) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut frontier: Vec<String> = vec![root.to_string()];
    let mut seen: HashSet<String> = HashSet::from([root.to_string()]);
    while let Some(cur) = frontier.pop() {
        let cur_lease = items.iter().find(|x| x.id == cur).and_then(|x| x.lease_id.clone());
        for it in items {
            if seen.contains(&it.id) || matches!(it.state, ItemState::Landed) {
                continue;
            }
            let depends = it.after.iter().any(|d| {
                leases.resolve_id(d) == cur
                    || (!leases.lease_to_item.contains_key(d) && cur_lease.as_deref() == Some(d.as_str()))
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

fn has_cycle<'a>(
    start: &'a str,
    by_id: &HashMap<&'a str, &'a QueueItem>,
    leases: &'a LeaseDepContext,
    visiting: &mut HashSet<&'a str>,
) -> bool {
    fn dfs<'a>(
        curr: &'a str,
        by_id: &HashMap<&'a str, &'a QueueItem>,
        leases: &'a LeaseDepContext,
        visiting: &mut HashSet<&'a str>,
        visited: &mut HashSet<&'a str>,
    ) -> bool {
        if !visiting.insert(curr) {
            return true;
        }
        if let Some(item) = by_id.get(curr) {
            for dep in &item.after {
                if leases.is_landed(dep) || leases.is_pending(dep) {
                    continue;
                }
                let resolved = leases.resolve_id(dep);
                if !visited.contains(resolved) && dfs(resolved, by_id, leases, visiting, visited) {
                    return true;
                }
            }
        }
        visiting.remove(curr);
        visited.insert(curr);
        false
    }
    let mut visited = HashSet::new();
    dfs(start, by_id, leases, visiting, &mut visited)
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
        }
    }

    #[test]
    fn priority_and_topo_order() {
        let items = vec![
            mk("a", Priority::Normal, 1, &[], ItemState::Queued),
            mk("b", Priority::High, 2, &["a"], ItemState::Queued),
            mk("c", Priority::High, 3, &[], ItemState::Queued),
        ];
        let plan = select_batch(&items, 4);
        // c (High, ready) -> a (Normal, ready) -> b (High, unblocked by a)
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
        // Child of an owned failure HOLDS (stays Queued, not batched, not quarantined).
        assert_eq!(plan.blocked, vec![("child".to_string(), "bad".to_string())]);
        assert!(plan.dep_cancelled.is_empty());
        assert_eq!(plan.dep_cycles, vec!["cyc1", "cyc2"]);
    }

    #[test]
    fn named_lease_deps_hold_pending_and_batch_on_submit() {
        // 1. Lease "a" is active/unsubmitted -> child "c" (after=["a"]) waits in Queued (not failed).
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
        assert!(plan1.blocked.is_empty(), "pending lease must not block-as-failed child");
        assert!(plan1.dep_cycles.is_empty());

        // 2. Once lease "a" submits, {a, b, c} schedule together in topological order!
        let mut a = mk("a-3333", Priority::Normal, 3, &[], ItemState::Queued);
        a.lease_id = Some("a".into());
        ctx.pending_leases.remove("a");
        ctx.lease_to_item.insert("a".into(), "a-3333".into());

        let plan2 = select_batch_with_leases(&[c.clone(), b.clone(), a], 4, &ctx);
        assert_eq!(plan2.batch, vec!["b-2222", "a-3333", "c-1111"]);
        assert!(plan2.blocked.is_empty());

        // 3. If "a" is quarantined, "c" holds behind it (blocked), never dep_failed.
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
        assert_eq!(plan3.blocked, vec![("c-1111".to_string(), "a-3333".to_string())]);
    }

    #[test]
    fn cancelled_ancestor_cascades_and_wins_over_failure() {
        let items = vec![
            mk("gone", Priority::Normal, 1, &[], ItemState::Quarantined(QuarantineReason::Cancelled)),
            mk("bad", Priority::Normal, 2, &[], ItemState::Quarantined(QuarantineReason::GateFailed)),
            mk("mid", Priority::Normal, 3, &["gone"], ItemState::Queued),
            mk("leaf", Priority::Normal, 4, &["mid", "bad"], ItemState::Queued),
            mk("reaped", Priority::Normal, 5, &[], ItemState::Quarantined(QuarantineReason::Abandoned)),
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
        let mut a = mk("a-1", Priority::Normal, 1, &[], ItemState::Quarantined(QuarantineReason::GateFailed));
        a.lease_id = Some("a".into());
        let b = mk("b-1", Priority::Normal, 2, &["a"], ItemState::Queued); // by lease name
        let c = mk("c-1", Priority::Normal, 3, &["b-1"], ItemState::Queued); // by item id
        let done = mk("d-1", Priority::Normal, 4, &["a-1"], ItemState::Landed);
        let other = mk("e-1", Priority::Normal, 5, &[], ItemState::Queued);
        let items = vec![a, b, c, done, other];
        let mut ds = unlanded_descendants(&items, "a-1", &LeaseDepContext::default());
        ds.sort();
        assert_eq!(ds, vec!["b-1", "c-1"]);

        // Lease "a" re-submitted as a newer item: dependents follow the lease to the new item.
        let mut ctx = LeaseDepContext::default();
        ctx.lease_to_item.insert("a".into(), "a-2".into());
        assert_eq!(unlanded_descendants(&items, "a-1", &ctx), Vec::<String>::new());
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
        let p1 = select_batch_with_impact(&items, 4, &LeaseDepContext::default(), &impacts, &policy, 10);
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
        let p2 = select_batch_with_impact(&rem1, 4, &LeaseDepContext::default(), &impacts, &policy, 10);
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
        let p3 = select_batch_with_impact(&rem2, 4, &LeaseDepContext::default(), &impacts, &policy, 10);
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
        let plan = select_batch_with_impact(&items, 4, &LeaseDepContext::default(), &impacts, &policy, 10);
        // `a1` picks `a2` (0 marginal targets) before `docs` (2 marginal targets), and excludes `big`
        // so the union stays <= 4 targets.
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
        // Fast runs first without barriers.
        let p1 = select_batch_with_impact(&items, 4, &LeaseDepContext::default(), &impacts, &policy, 10);
        assert_eq!(p1.batch, vec!["f1"]);

        // Once fast lands, the two barriers co-batch cleanly together.
        let rem: Vec<QueueItem> = items
            .into_iter()
            .filter(|i| i.id != "f1")
            .collect();
        let p2 = select_batch_with_impact(&rem, 4, &LeaseDepContext::default(), &impacts, &policy, 10);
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
        // At t=309 (age 299 < 300): fast runs first.
        let before = select_batch_with_impact(&items, 4, &LeaseDepContext::default(), &impacts, &policy, 309);
        assert_eq!(before.batch, vec!["fresh_fast"]);

        // At t=310 (age 300 >= 300): overdue barrier jumps ahead and does NOT pull fresh_fast.
        let overdue = select_batch_with_impact(&items, 4, &LeaseDepContext::default(), &impacts, &policy, 310);
        assert_eq!(overdue.batch, vec!["old_barrier"]);
    }

    #[test]
    fn impact_scheduler_respects_priority_and_after_deps() {
        let items = vec![
            mk("low_fast", Priority::Low, 1, &[], ItemState::Queued),
            mk("hi_barrier", Priority::High, 2, &[], ItemState::Queued),
            mk("normal_parent", Priority::Normal, 3, &[], ItemState::Queued),
            mk("normal_child", Priority::Normal, 4, &["normal_parent"], ItemState::Queued),
        ];
        let impacts = HashMap::from([
            ("low_fast".into(), mk_scoped(&["//site:smoke"])),
            ("hi_barrier".into(), mk_barrier()),
            ("normal_parent".into(), mk_scoped(&["//a:t", "//b:t"])),
            ("normal_child".into(), mk_scoped(&["//a:t"])),
        ]);
        let policy = ImpactSchedulePolicy::default();
        // Priority High beats Low/Normal even if hi_barrier is a Barrier.
        let p1 = select_batch_with_impact(&items, 4, &LeaseDepContext::default(), &impacts, &policy, 10);
        assert_eq!(p1.batch, vec!["hi_barrier"]);

        // Remaining Normal items: parent must precede child despite child having fewer targets,
        // and Low-priority `low_fast` trails behind them in the remaining fast-lane slot.
        let rem: Vec<QueueItem> = items.into_iter().filter(|i| i.id != "hi_barrier").collect();
        let p2 = select_batch_with_impact(&rem, 4, &LeaseDepContext::default(), &impacts, &policy, 10);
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
        let plan = select_batch_with_impact(&items, 4, &LeaseDepContext::default(), &impacts, &policy, 10);
        assert_eq!(plan.batch, vec!["upstream", "downstream"]);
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
    fn pruned_and_replaced_after_deps_agree_between_scheduler_and_batch_deps_respected() {
        // Exact production regression (sc-rs batches #1109..#1163):
        // `site-rosetta-sunset-7ac168d7` was replaced by `site-rosetta-sunset-e0752029` (landed)
        // and pruned from `state.items`, AND the lease `site-rosetta-sunset` was already reaped
        // (absent from live `LeaseDepContext`, only recorded on `item.lease_id`).
        let mut landed_parent = mk("site-rosetta-sunset-e0752029", Priority::Normal, 10, &[], ItemState::Landed);
        landed_parent.lease_id = Some("site-rosetta-sunset".into());
        let child = mk(
            "macos-x64-au-web-demo-92062dee",
            Priority::Normal,
            20,
            &["site-rosetta-sunset", "site-rosetta-sunset-7ac168d7"],
            ItemState::Queued,
        );
        let items = vec![landed_parent, child.clone()];
        let raw_leases = LeaseDepContext::default();
        let impacts = HashMap::from([(child.id.clone(), mk_scoped(&["//site:smoke_test"]))]);

        let plan = select_batch_with_impact(
            &items,
            4,
            &raw_leases,
            &impacts,
            &ImpactSchedulePolicy::default(),
            30,
        );
        assert_eq!(plan.batch, vec![child.id.clone()]);
        assert!(plan.dep_cancelled.is_empty());
        assert!(
            batch_deps_respected(&[child], &items, &raw_leases, &HashSet::new()),
            "batch_deps_respected MUST agree with scheduler for pruned/reaped landed deps"
        );
    }

    #[test]
    fn unpruned_replacement_chain_satisfies_after_dep_without_cancelling_or_deferring() {
        let mut old = mk(
            "parent-old",
            Priority::Normal,
            1,
            &[],
            ItemState::Quarantined(QuarantineReason::Cancelled),
        );
        old.failure_summary = Some("replaced by parent-mid".into());
        let mut mid = mk(
            "parent-mid",
            Priority::Normal,
            2,
            &[],
            ItemState::Quarantined(QuarantineReason::Cancelled),
        );
        mid.failure_summary = Some("replaced by parent-new".into());

        // Case 1: replacement `parent-new` is Landed -> dependent is immediately runnable and respected.
        let new_landed = mk("parent-new", Priority::Normal, 3, &[], ItemState::Landed);
        let child = mk("child", Priority::Normal, 4, &["parent-old"], ItemState::Queued);
        let items_landed = vec![old.clone(), mid.clone(), new_landed, child.clone()];
        let plan_landed = select_batch(&items_landed, 4);
        assert!(plan_landed.dep_cancelled.is_empty());
        assert_eq!(plan_landed.batch, vec!["child"]);
        assert!(batch_deps_respected(
            &[child.clone()],
            &items_landed,
            &LeaseDepContext::default(),
            &HashSet::new()
        ));

        // Case 2: replacement `parent-new` is still Queued -> co-batched in order `[parent-new, child]`,
        // and `[child]` alone is NOT respected (preserves ordering + bisect safety).
        let new_queued = mk("parent-new", Priority::Normal, 3, &[], ItemState::Queued);
        let items_queued = vec![old.clone(), mid.clone(), new_queued.clone(), child.clone()];
        let plan_queued = select_batch(&items_queued, 4);
        assert!(plan_queued.dep_cancelled.is_empty());
        assert_eq!(plan_queued.batch, vec!["parent-new", "child"]);
        assert!(!batch_deps_respected(
            &[child.clone()],
            &items_queued,
            &LeaseDepContext::default(),
            &HashSet::new()
        ));
        assert!(batch_deps_respected(
            &[new_queued.clone(), child.clone()],
            &items_queued,
            &LeaseDepContext::default(),
            &HashSet::new()
        ));

        // Case 3: if `parent-new` was quarantined during bisect, `[child]` is deferred.
        let q_bisect = HashSet::from(["parent-new".to_string()]);
        assert!(!batch_deps_respected(
            &[child],
            &items_queued,
            &LeaseDepContext::default(),
            &q_bisect
        ));

        // Case 4: genuine cancellation (not `replaced by ...`) STILL cascades `dep_cancelled`.
        let mut cancelled = mk(
            "dead-parent",
            Priority::Normal,
            1,
            &[],
            ItemState::Quarantined(QuarantineReason::Cancelled),
        );
        cancelled.failure_summary = Some("cancelled by user".into());
        let orphan = mk("orphan", Priority::Normal, 2, &["dead-parent"], ItemState::Queued);
        let plan_cancel = select_batch(&[cancelled, orphan], 4);
        assert!(plan_cancel.batch.is_empty());
        assert_eq!(
            plan_cancel.dep_cancelled,
            vec![("orphan".into(), "dead-parent".into())]
        );
    }
}
