use std::collections::{HashMap, HashSet};

use crate::core::state::{ItemState, QueueItem};

/// Result of inspecting the queue for the next runnable batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulePlan {
    /// Ordered batch of item IDs ready to apply and verify together.
    /// Every dependency of an item in `batch` is either already `Landed`
    /// or appears earlier in `batch`.
    pub batch: Vec<String>,
    /// Queued items whose `--after` dependency is already `Quarantined`.
    pub dep_failed: Vec<String>,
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

/// Select the next deterministic priority + topological batch from `items`.
pub fn select_batch(items: &[QueueItem], max_batch: usize) -> SchedulePlan {
    let limit = max_batch.max(1);
    let by_id: HashMap<&str, &QueueItem> = items.iter().map(|i| (i.id.as_str(), i)).collect();

    let mut landed: HashSet<&str> = HashSet::new();
    let mut quarantined: HashSet<&str> = HashSet::new();
    let mut queued: Vec<&QueueItem> = Vec::new();

    for item in items {
        match item.state {
            ItemState::Landed => {
                landed.insert(item.id.as_str());
            }
            ItemState::Quarantined(_) => {
                quarantined.insert(item.id.as_str());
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

    // 1. Detect dependency failures and dependency cycles among queued items.
    let mut dep_failed = Vec::new();
    let mut dep_cycles = Vec::new();
    let mut blocked: HashSet<&str> = HashSet::new();

    for item in &queued {
        if has_quarantined_ancestor(item.id.as_str(), &by_id, &quarantined, &mut HashSet::new()) {
            dep_failed.push(item.id.clone());
            blocked.insert(item.id.as_str());
            continue;
        }
        if has_cycle(item.id.as_str(), &by_id, &mut HashSet::new()) {
            dep_cycles.push(item.id.clone());
            blocked.insert(item.id.as_str());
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
            if blocked.contains(id) || admitted.contains(id) {
                continue;
            }
            let deps_ready = item.after.iter().all(|dep| {
                if admitted.contains(dep.as_str()) {
                    true
                } else {
                    // Missing unknown dep is treated as already satisfied only if absent from queue?
                    // Safer: unknown dep blocks unless it does not exist anywhere.
                    !by_id.contains_key(dep.as_str())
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
        dep_failed,
        dep_cycles,
    }
}

fn has_quarantined_ancestor<'a>(
    id: &'a str,
    by_id: &HashMap<&'a str, &'a QueueItem>,
    quarantined: &HashSet<&'a str>,
    visiting: &mut HashSet<&'a str>,
) -> bool {
    if !visiting.insert(id) {
        return false;
    }
    if let Some(item) = by_id.get(id) {
        for dep in &item.after {
            if quarantined.contains(dep.as_str()) {
                return true;
            }
            if has_quarantined_ancestor(dep.as_str(), by_id, quarantined, visiting) {
                return true;
            }
        }
    }
    visiting.remove(id);
    false
}

fn has_cycle<'a>(
    start: &'a str,
    by_id: &HashMap<&'a str, &'a QueueItem>,
    visiting: &mut HashSet<&'a str>,
) -> bool {
    fn dfs<'a>(
        curr: &'a str,
        by_id: &HashMap<&'a str, &'a QueueItem>,
        visiting: &mut HashSet<&'a str>,
        visited: &mut HashSet<&'a str>,
    ) -> bool {
        if !visiting.insert(curr) {
            return true;
        }
        if let Some(item) = by_id.get(curr) {
            for dep in &item.after {
                if !visited.contains(dep.as_str())
                    && dfs(dep.as_str(), by_id, visiting, visited)
                {
                    return true;
                }
            }
        }
        visiting.remove(curr);
        visited.insert(curr);
        false
    }
    let mut visited = HashSet::new();
    dfs(start, by_id, visiting, &mut visited)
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
        assert!(plan.dep_failed.is_empty());
        assert!(plan.dep_cycles.is_empty());
    }

    #[test]
    fn detects_dep_failed_and_cycles() {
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
        assert_eq!(plan.dep_failed, vec!["child"]);
        assert_eq!(plan.dep_cycles, vec!["cyc1", "cyc2"]);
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
