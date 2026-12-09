use std::collections::{HashMap, HashSet};

use crate::core::state::{ItemState, QueueItem};

/// Result of inspecting the queue for the next runnable batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulePlan {
    /// Ordered batch of item IDs ready to apply and verify together.
    /// Every dependency of an item in `batch` is either already `Landed`
    /// or appears earlier in `batch`.
    pub batch: Vec<String>,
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

/// Compute effective batch size with adaptive narrowing after consecutive failures.
pub fn adaptive_batch_size(configured: usize, adaptive: bool, consecutive_failures: u32) -> usize {
    let base = configured.max(1);
    if !adaptive || consecutive_failures == 0 {
        return base;
    }
    let shift = consecutive_failures.min(16);
    (base >> shift).max(1)
}

/// Resolution context mapping workspace/lease names in `after` to live queue items or lease states.
#[derive(Debug, Clone, Default)]
pub struct LeaseDepContext {
    /// Active or Claimable leases that have not yet submitted an item: dependents stay Queued.
    pub pending_leases: HashSet<String>,
    /// Leases that have already landed on target: dependencies are immediately satisfied.
    pub landed_leases: HashSet<String>,
    /// Mapping from lease name -> latest submitted `QueueItem.id`.
    pub lease_to_item: HashMap<String, String>,
}

impl LeaseDepContext {
    /// Resolve a dependency entry (`after` token) to a `QueueItem.id` if it names a submitted lease,
    /// returning the original string when it is already an item ID.
    pub fn resolve_id<'a>(&'a self, dep: &'a str) -> &'a str {
        self.lease_to_item.get(dep).map(String::as_str).unwrap_or(dep)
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
    let limit = max_batch.max(1);
    let by_id: HashMap<&str, &QueueItem> = items.iter().map(|i| (i.id.as_str(), i)).collect();

    // Build effective lease->item map, supplementing caller context with any item.lease_id entries.
    let mut effective_ctx = leases.clone();
    let mut best_by_lease: HashMap<&str, (u64, &str)> = HashMap::new();
    for item in items {
        if let Some(ref lid) = item.lease_id {
            if !effective_ctx.lease_to_item.contains_key(lid)
                && !effective_ctx.pending_leases.contains(lid)
                && !effective_ctx.landed_leases.contains(lid)
            {
                let entry = best_by_lease.entry(lid.as_str()).or_insert((item.submitted_at, item.id.as_str()));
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

    // 2. Greedily admit ready items into the batch while respecting topological order.
    let mut batch: Vec<String> = Vec::new();
    let mut admitted: HashSet<&str> = landed.clone();
    let mut progress = true;

    while batch.len() < limit && progress {
        progress = false;
        for item in &queued {
            let id = item.id.as_str();
            if held.contains(id) || admitted.contains(id) {
                continue;
            }
            let deps_ready = item.after.iter().all(|dep| {
                if effective_ctx.is_landed(dep) {
                    return true;
                }
                if effective_ctx.is_pending(dep) {
                    // Unsubmitted active/claimable lease: hold in Queued without failing.
                    return false;
                }
                let resolved = effective_ctx.resolve_id(dep);
                if admitted.contains(resolved) {
                    true
                } else {
                    !by_id.contains_key(resolved)
                }
            });
            if deps_ready {
                batch.push(item.id.clone());
                admitted.insert(id);
                progress = true;
                break; // Re-scan from highest priority now that `id` is admitted!
            }
        }
    }

    SchedulePlan {
        batch,
        blocked,
        dep_cancelled,
        dep_cycles,
    }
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
}
