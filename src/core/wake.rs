//! Pure sans-IO wake doorbell policy and exhaustive BFS formal verification model.
//!
//! Models the exact interaction between:
//! - Writers (`ledger.log` append + `wake/<id>` ring under `state.lock`),
//! - Compaction pruning (`prune_stale_wakes` removing only non-live bells),
//! - Adversarial external deletion (`rm -rf .git/mq/wake/*`), and
//! - A per-item watcher (`kqueue` `EVFILT_VNODE` on `wake/<id>` only).
//!
//! Exact bisimulation quotienting renumbers live inodes canonically into `{1, 2}`,
//! reducing the state space to a tiny finite graph explored 100% exhaustively in ms.

use std::collections::BTreeSet;

use crate::core::state::ItemState;

/// Canonical filename for a per-task wake doorbell inside `.git/mq/wake/`.
/// Shared by `MqPaths::wake_path` and `prune_stale_wakes` so pruning never mismatches.
pub fn sanitize_wake_filename(id: &str) -> String {
    let safe: String = id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if safe.is_empty() || safe == "." || safe == ".." {
        "_".to_string()
    } else {
        safe
    }
}

/// True when a queue item is still live and its `wake/<id>` doorbell must be preserved.
pub fn is_item_live(state: &ItemState) -> bool {
    match state {
        ItemState::Queued | ItemState::Testing => true,
        ItemState::Quarantined(reason) => !reason.is_cancellation(),
        ItemState::Landed => false,
    }
}

/// Compute the exact set of sanitized `wake/` filenames that compaction must retain.
pub fn collect_live_wake_filenames(
    live_item_ids: &[&str],
    live_wt_lease_names: &[&str],
    live_core_lease_ids: &[&str],
) -> BTreeSet<String> {
    let mut keep = BTreeSet::new();
    for id in live_item_ids {
        keep.insert(sanitize_wake_filename(id));
    }
    for name in live_wt_lease_names {
        keep.insert(sanitize_wake_filename(name));
    }
    for id in live_core_lease_ids {
        keep.insert(sanitize_wake_filename(id));
    }
    keep
}

#[cfg(test)]
pub mod prover {
    use std::collections::{HashMap, VecDeque};

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub enum WriteMode {
        /// `open(O_CREAT|O_WRONLY|O_TRUNC)` + single `write`: keeps inode, fires `NOTE_WRITE`.
        InPlace,
        /// `write(tmp)` + `rename(tmp, wake/<id>)`: replaces inode, fires `NOTE_DELETE`.
        AtomicRename,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct ProtocolConfig {
        pub write_mode: WriteMode,
        pub ring_on_remove: bool,
        pub arm_before_read: bool,
        pub prune_only_dead: bool,
    }

    impl ProtocolConfig {
        pub const SOUND_IN_PLACE: Self = Self {
            write_mode: WriteMode::InPlace,
            ring_on_remove: true,
            arm_before_read: true,
            prune_only_dead: true,
        };

        pub const SOUND_ATOMIC_RENAME: Self = Self {
            write_mode: WriteMode::AtomicRename,
            ring_on_remove: true,
            arm_before_read: true,
            prune_only_dead: true,
        };
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub enum TaskPhase {
        Live0,
        Live1,
        Terminal,
        Removed,
    }

    impl TaskPhase {
        fn is_live(self) -> bool {
            matches!(self, Self::Live0 | Self::Live1)
        }

        fn is_done(self) -> bool {
            matches!(self, Self::Terminal | Self::Removed)
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct WatchFd {
        pub inode: u8,
        pub pending: bool,
        pub unlinked: bool,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub enum WatcherPc {
        Arm,
        ReadLedger,
        EnsureBell,
        Wait,
        Sleeping,
        Done,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct ModelState {
        pub a: TaskPhase,
        pub b: TaskPhase,
        /// Canonical inode of `wake/A` on disk (`Some(1 | 2)` or `None`).
        pub bell_a: Option<u8>,
        /// Whether `wake/B` exists on disk.
        pub bell_b: bool,
        /// Watcher(A)'s `kqueue` vnode watch on `wake/A` ONLY.
        pub fd_a: Option<WatchFd>,
        pub pc: WatcherPc,
        /// Snapshot of `a.is_done()` captured by ReadLedger in broken read-before-arm mode.
        pub read_saw_done: bool,
        /// Remaining adversarial external deletions of `wake/A`.
        pub ext_del_budget: u8,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Action {
        WriteA,
        FinishA,
        RemoveA,
        WriteB,
        FinishB,
        CompactAndPrune,
        ExternalDeleteWakeA,
        WatcherStep,
    }

    #[derive(Debug, Clone)]
    pub struct ProofSummary {
        pub states_explored: usize,
        pub transitions_checked: usize,
        pub max_reregistrations_on_live_a: usize,
    }

    #[derive(Debug, Clone)]
    pub struct Counterexample {
        pub invariant: &'static str,
        pub state: ModelState,
        pub trace: Vec<Action>,
    }

    const FRESH_INODE: u8 = 3;

    impl ModelState {
        /// Exact bisimulation quotient: renumber live inodes into `{1, 2}` preserving
        /// exact equality/inequality between `bell_a` and `fd_a.inode`.
        fn canonicalize(mut self) -> Self {
            match (self.bell_a, self.fd_a) {
                (Some(bi), Some(mut fd)) => {
                    if bi == fd.inode {
                        self.bell_a = Some(1);
                        fd.inode = 1;
                    } else {
                        self.bell_a = Some(2);
                        fd.inode = 1;
                    }
                    self.fd_a = Some(fd);
                }
                (Some(_), None) => {
                    self.bell_a = Some(1);
                }
                (None, Some(mut fd)) => {
                    fd.inode = 1;
                    self.fd_a = Some(fd);
                }
                (None, None) => {}
            }
            self
        }

        fn ring_bell_a(&mut self, mode: WriteMode) {
            match mode {
                WriteMode::InPlace => match self.bell_a {
                    Some(cur_inode) => {
                        if let Some(ref mut fd) = self.fd_a {
                            if fd.inode == cur_inode {
                                fd.pending = true;
                            }
                        }
                    }
                    None => {
                        self.bell_a = Some(FRESH_INODE);
                    }
                },
                WriteMode::AtomicRename => {
                    let old_inode = self.bell_a;
                    self.bell_a = Some(FRESH_INODE);
                    if let (Some(old), Some(ref mut fd)) = (old_inode, self.fd_a.as_mut()) {
                        if fd.inode == old {
                            fd.pending = true;
                            fd.unlinked = true;
                        }
                    }
                }
            }
        }

        fn unlink_bell_a(&mut self) {
            let old_inode = self.bell_a.take();
            if let (Some(old), Some(ref mut fd)) = (old_inode, self.fd_a.as_mut()) {
                if fd.inode == old {
                    fd.pending = true;
                    fd.unlinked = true;
                }
            }
        }

        /// Mirrors `DirWatcher::drain_pending()` on macOS `kqueue(EVFILT_VNODE)`.
        fn watcher_arm(&mut self) -> bool {
            let mut reregistered = false;
            if self.fd_a.is_none() {
                if let Some(inode) = self.bell_a {
                    self.fd_a = Some(WatchFd {
                        inode,
                        pending: false,
                        unlinked: false,
                    });
                }
            }
            if let Some(mut fd) = self.fd_a {
                if fd.pending {
                    let was_unlinked = fd.unlinked;
                    fd.pending = false;
                    if was_unlinked {
                        reregistered = true;
                        self.fd_a = self.bell_a.map(|inode| WatchFd {
                            inode,
                            pending: false,
                            unlinked: false,
                        });
                    } else {
                        self.fd_a = Some(fd);
                    }
                }
            }
            reregistered
        }

        fn step(&self, action: Action, cfg: ProtocolConfig) -> Option<(Self, bool)> {
            let mut s = *self;
            let mut live_rereg = false;
            match action {
                Action::WriteA => {
                    if s.a != TaskPhase::Live0 {
                        return None;
                    }
                    s.a = TaskPhase::Live1;
                    s.ring_bell_a(cfg.write_mode);
                }
                Action::FinishA => {
                    if !s.a.is_live() {
                        return None;
                    }
                    s.a = TaskPhase::Terminal;
                    s.ring_bell_a(cfg.write_mode);
                }
                Action::RemoveA => {
                    if !s.a.is_live() {
                        return None;
                    }
                    s.a = TaskPhase::Removed;
                    if cfg.ring_on_remove {
                        s.ring_bell_a(cfg.write_mode);
                    }
                }
                Action::WriteB => {
                    if s.b != TaskPhase::Live0 {
                        return None;
                    }
                    s.b = TaskPhase::Live1;
                    s.bell_b = true;
                }
                Action::FinishB => {
                    if !s.b.is_live() {
                        return None;
                    }
                    s.b = TaskPhase::Terminal;
                    s.bell_b = true;
                }
                Action::CompactAndPrune => {
                    if !s.a.is_live() || !cfg.prune_only_dead {
                        s.unlink_bell_a();
                    }
                    if !s.b.is_live() {
                        s.bell_b = false;
                    }
                }
                Action::ExternalDeleteWakeA => {
                    if s.ext_del_budget == 0 || s.bell_a.is_none() {
                        return None;
                    }
                    s.ext_del_budget -= 1;
                    s.unlink_bell_a();
                }
                Action::WatcherStep => {
                    if cfg.arm_before_read {
                        match s.pc {
                            WatcherPc::Arm => {
                                let rereg = s.watcher_arm();
                                if rereg && s.a.is_live() {
                                    live_rereg = true;
                                }
                                s.pc = WatcherPc::ReadLedger;
                            }
                            WatcherPc::ReadLedger => {
                                if s.a.is_done() {
                                    s.pc = WatcherPc::Done;
                                } else if s.fd_a.is_none() {
                                    s.pc = WatcherPc::EnsureBell;
                                } else {
                                    s.pc = WatcherPc::Wait;
                                }
                            }
                            WatcherPc::EnsureBell => {
                                // Atomic O_CREAT | O_EXCL: creates bell only if absent.
                                if s.bell_a.is_none() {
                                    s.bell_a = Some(FRESH_INODE);
                                }
                                s.pc = WatcherPc::Arm;
                            }
                            WatcherPc::Wait => match s.fd_a {
                                Some(mut fd) if fd.pending => {
                                    let was_unlinked = fd.unlinked;
                                    fd.pending = false;
                                    if was_unlinked {
                                        if s.a.is_live() {
                                            live_rereg = true;
                                        }
                                        s.fd_a = s.bell_a.map(|inode| WatchFd {
                                            inode,
                                            pending: false,
                                            unlinked: false,
                                        });
                                    } else {
                                        s.fd_a = Some(fd);
                                    }
                                    s.pc = WatcherPc::Arm;
                                }
                                Some(_) => {
                                    s.pc = WatcherPc::Sleeping;
                                }
                                None => {
                                    s.pc = WatcherPc::Arm;
                                }
                            },
                            WatcherPc::Sleeping => {
                                // Can only wake from Sleeping when kqueue delivers an event.
                                let mut fd = s.fd_a?;
                                if !fd.pending {
                                    return None;
                                }
                                let was_unlinked = fd.unlinked;
                                fd.pending = false;
                                if was_unlinked {
                                    if s.a.is_live() {
                                        live_rereg = true;
                                    }
                                    s.fd_a = s.bell_a.map(|inode| WatchFd {
                                        inode,
                                        pending: false,
                                        unlinked: false,
                                    });
                                } else {
                                    s.fd_a = Some(fd);
                                }
                                s.pc = WatcherPc::Arm;
                            }
                            WatcherPc::Done => return None,
                        }
                    } else {
                        // Intentionally broken read-before-arm ordering for falsification testing:
                        // ReadLedger -> Arm -> Wait.
                        match s.pc {
                            WatcherPc::ReadLedger => {
                                s.read_saw_done = s.a.is_done();
                                if s.read_saw_done {
                                    s.pc = WatcherPc::Done;
                                } else {
                                    s.pc = WatcherPc::Arm;
                                }
                            }
                            WatcherPc::Arm => {
                                s.watcher_arm();
                                if s.fd_a.is_none() {
                                    s.pc = WatcherPc::EnsureBell;
                                } else {
                                    s.pc = WatcherPc::Wait;
                                }
                            }
                            WatcherPc::EnsureBell => {
                                if s.bell_a.is_none() {
                                    s.bell_a = Some(FRESH_INODE);
                                }
                                s.pc = WatcherPc::ReadLedger;
                            }
                            WatcherPc::Wait => match s.fd_a {
                                Some(mut fd) if fd.pending => {
                                    fd.pending = false;
                                    s.fd_a = Some(fd);
                                    s.pc = WatcherPc::ReadLedger;
                                }
                                Some(_) => s.pc = WatcherPc::Sleeping,
                                None => s.pc = WatcherPc::ReadLedger,
                            },
                            WatcherPc::Sleeping => {
                                let mut fd = s.fd_a?;
                                if !fd.pending {
                                    return None;
                                }
                                fd.pending = false;
                                s.fd_a = Some(fd);
                                s.pc = WatcherPc::ReadLedger;
                            }
                            WatcherPc::Done => return None,
                        }
                    }
                }
            }
            Some((s.canonicalize(), live_rereg))
        }
    }

    const ALL_ACTIONS: [Action; 8] = [
        Action::WriteA,
        Action::FinishA,
        Action::RemoveA,
        Action::WriteB,
        Action::FinishB,
        Action::CompactAndPrune,
        Action::ExternalDeleteWakeA,
        Action::WatcherStep,
    ];

    fn reconstruct_trace(
        parent: &HashMap<ModelState, (ModelState, Action)>,
        mut cur: ModelState,
    ) -> Vec<Action> {
        let mut trace = Vec::new();
        while let Some(&(prev, act)) = parent.get(&cur) {
            trace.push(act);
            cur = prev;
        }
        trace.reverse();
        trace
    }

    /// Exhaustively verify all 4 wake protocol invariants across 100% of reachable states.
    pub fn prove_wake_protocol(cfg: ProtocolConfig) -> Result<ProofSummary, Counterexample> {
        let start_pc = if cfg.arm_before_read {
            WatcherPc::Arm
        } else {
            WatcherPc::ReadLedger
        };
        let roots = [
            ModelState {
                a: TaskPhase::Live0,
                b: TaskPhase::Live0,
                bell_a: Some(1),
                bell_b: true,
                fd_a: None,
                pc: start_pc,
                read_saw_done: false,
                ext_del_budget: 1,
            },
            ModelState {
                a: TaskPhase::Live0,
                b: TaskPhase::Live0,
                bell_a: None,
                bell_b: false,
                fd_a: None,
                pc: start_pc,
                read_saw_done: false,
                ext_del_budget: 1,
            },
        ];

        let mut visited: HashMap<ModelState, usize> = HashMap::new();
        let mut parent: HashMap<ModelState, (ModelState, Action)> = HashMap::new();
        let mut queue: VecDeque<ModelState> = VecDeque::new();
        for root in roots {
            let r = root.canonicalize();
            if visited.insert(r, 0).is_none() {
                queue.push_back(r);
            }
        }

        let mut transitions_checked = 0usize;
        let mut max_live_rereg = 0usize;

        while let Some(cur) = queue.pop_front() {
            let cur_rereg = visited[&cur];

            // Invariant 1: Zero Lost Wakeups — never Sleeping quietly after A is done.
            if cur.pc == WatcherPc::Sleeping
                && cur.a.is_done()
                && cur.fd_a.is_some_and(|f| !f.pending)
            {
                return Err(Counterexample {
                    invariant: "ZeroLostWakeups",
                    state: cur,
                    trace: reconstruct_trace(&parent, cur),
                });
            }

            // Invariant 4: No quiet unlinked fd (kqueue always raises pending on unlink).
            if cur.fd_a.is_some_and(|f| f.unlinked && !f.pending) {
                return Err(Counterexample {
                    invariant: "NoUnlinkedQuietFd",
                    state: cur,
                    trace: reconstruct_trace(&parent, cur),
                });
            }

            // Invariant 5 (Liveness without polling): from ANY reachable state where A is done,
            // WatcherStep alone must reach Done in <= 6 steps with zero timers.
            if cur.a.is_done() && cur.pc != WatcherPc::Done {
                let mut probe = cur;
                let mut reached = false;
                for _ in 0..8 {
                    if probe.pc == WatcherPc::Done {
                        reached = true;
                        break;
                    }
                    let Some((next, _)) = probe.step(Action::WatcherStep, cfg) else {
                        break;
                    };
                    probe = next;
                }
                if !reached && probe.pc != WatcherPc::Done {
                    return Err(Counterexample {
                        invariant: "BoundedTerminationWithoutPolling",
                        state: cur,
                        trace: reconstruct_trace(&parent, cur),
                    });
                }
            }

            for action in ALL_ACTIONS {
                let Some((next, live_rereg)) = cur.step(action, cfg) else {
                    continue;
                };
                transitions_checked += 1;

                // Invariant 2: Zero Cross-Task Spurious Wakeups from task B.
                if matches!(action, Action::WriteB | Action::FinishB) {
                    let prev_pending = cur.fd_a.is_some_and(|f| f.pending);
                    let next_pending = next.fd_a.is_some_and(|f| f.pending);
                    if !prev_pending && next_pending {
                        let mut trace = reconstruct_trace(&parent, cur);
                        trace.push(action);
                        return Err(Counterexample {
                            invariant: "ZeroCrossTaskSpuriousWakeups",
                            state: next,
                            trace,
                        });
                    }
                }

                // Invariant 3: Compaction never prunes a live bell and always prunes dead bells.
                if action == Action::CompactAndPrune {
                    if cur.a.is_live() && cur.bell_a.is_some() && next.bell_a.is_none() {
                        let mut trace = reconstruct_trace(&parent, cur);
                        trace.push(action);
                        return Err(Counterexample {
                            invariant: "ZeroLiveBellPrune",
                            state: next,
                            trace,
                        });
                    }
                    if !cur.a.is_live() && next.bell_a.is_some() {
                        let mut trace = reconstruct_trace(&parent, cur);
                        trace.push(action);
                        return Err(Counterexample {
                            invariant: "StaleBellPruned",
                            state: next,
                            trace,
                        });
                    }
                    if !cur.b.is_live() && next.bell_b {
                        let mut trace = reconstruct_trace(&parent, cur);
                        trace.push(action);
                        return Err(Counterexample {
                            invariant: "StaleBellPruned",
                            state: next,
                            trace,
                        });
                    }
                }

                let next_rereg = cur_rereg + usize::from(live_rereg);
                if next_rereg > max_live_rereg {
                    max_live_rereg = next_rereg;
                }

                if let std::collections::hash_map::Entry::Vacant(e) = visited.entry(next) {
                    e.insert(next_rereg);
                    parent.insert(next, (cur, action));
                    queue.push_back(next);
                }
            }
        }

        Ok(ProofSummary {
            states_explored: visited.len(),
            transitions_checked,
            max_reregistrations_on_live_a: max_live_rereg,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::prover::*;
    use super::*;
    use crate::core::state::QuarantineReason;

    #[test]
    fn exhaustive_bfs_proves_in_place_wake_protocol_sound() {
        let summary = prove_wake_protocol(ProtocolConfig::SOUND_IN_PLACE)
            .expect("in-place wake protocol must satisfy all invariants");
        assert!(summary.states_explored > 50, "non-trivial state space");
        assert!(
            summary.max_reregistrations_on_live_a <= 1,
            "unexpected live reregistrations: {summary:?}"
        );
        eprintln!("PROVED SOUND (in-place): {summary:?}");
    }

    #[test]
    fn exhaustive_bfs_proves_atomic_rename_also_sound_but_higher_reregistration_churn() {
        let in_place = prove_wake_protocol(ProtocolConfig::SOUND_IN_PLACE).unwrap();
        let rename = prove_wake_protocol(ProtocolConfig::SOUND_ATOMIC_RENAME).unwrap();
        assert!(
            rename.max_reregistrations_on_live_a > in_place.max_reregistrations_on_live_a,
            "atomic rename causes strictly more fd re-registrations vs in-place: in_place={in_place:?} rename={rename:?}"
        );
        eprintln!("PROVED SOUND (atomic-rename): {rename:?}");
    }

    #[test]
    fn falsification_missing_ring_on_remove_caught_by_bfs() {
        let bad = ProtocolConfig {
            ring_on_remove: false,
            ..ProtocolConfig::SOUND_IN_PLACE
        };
        let err = prove_wake_protocol(bad)
            .expect_err("omitting wake ring on remove must produce a lost-wakeup counterexample");
        assert!(
            matches!(
                err.invariant,
                "ZeroLostWakeups" | "BoundedTerminationWithoutPolling"
            ),
            "unexpected invariant: {err:?}"
        );
    }

    #[test]
    fn falsification_read_before_arm_caught_by_bfs() {
        let bad = ProtocolConfig {
            arm_before_read: false,
            ..ProtocolConfig::SOUND_IN_PLACE
        };
        let err = prove_wake_protocol(bad)
            .expect_err("read-before-arm ordering must produce a lost-wakeup counterexample");
        assert!(
            matches!(
                err.invariant,
                "ZeroLostWakeups" | "BoundedTerminationWithoutPolling"
            ),
            "unexpected invariant: {err:?}"
        );
    }

    #[test]
    fn falsification_pruning_live_bell_caught_by_bfs() {
        let bad = ProtocolConfig {
            prune_only_dead: false,
            ..ProtocolConfig::SOUND_IN_PLACE
        };
        let err = prove_wake_protocol(bad)
            .expect_err("pruning live bell must violate ZeroLiveBellPrune");
        assert_eq!(err.invariant, "ZeroLiveBellPrune");
    }

    #[test]
    fn live_wake_filename_sanitization_and_liveness_rules() {
        assert_eq!(sanitize_wake_filename("feat/a:1"), "feat_a_1");
        assert_eq!(sanitize_wake_filename(".."), "_");
        assert_eq!(sanitize_wake_filename(""), "_");
        assert!(is_item_live(&ItemState::Queued));
        assert!(is_item_live(&ItemState::Testing));
        assert!(is_item_live(&ItemState::Quarantined(
            QuarantineReason::GateFailed
        )));
        assert!(!is_item_live(&ItemState::Quarantined(
            QuarantineReason::Cancelled
        )));
        assert!(!is_item_live(&ItemState::Landed));

        let keep = collect_live_wake_filenames(&["feat/a-1"], &["wt/1"], &["core:1"]);
        assert!(keep.contains("feat_a-1"));
        assert!(keep.contains("wt_1"));
        assert!(keep.contains("core_1"));
    }
}
