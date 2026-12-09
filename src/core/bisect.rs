use crate::core::state::BisectNode;

/// Mode for isolating failing batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BisectMode {
    #[default]
    Binary,
    Linear,
    None,
}

impl BisectMode {
    pub fn parse_str(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "linear" => Self::Linear,
            "none" => Self::None,
            _ => Self::Binary,
        }
    }
}

/// Outcome returned by the caller's batch verification callback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchCheck<F> {
    /// Batch passed verification AND was landed (advancing the base).
    PassedAndLanded,
    /// Batch failed verification (or rebase) with failure metadata.
    Failed(F),
    /// Concurrent external push or transient abort: stop bisect cleanly without quarantining.
    Aborted,
    /// Sub-batch cannot be verified right now (an item's dependency was quarantined earlier in
    /// this bisect, so it must HOLD per `formal/tla/StackOwnership.tla`). Multi-item batches are
    /// split without verifying; single items are returned as `deferred` (back to `Queued`), and
    /// sibling sub-batches continue.
    Deferred,
}

/// Complete result of running speculative batch + bisect on an input batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BisectOutcome<T, F> {
    pub landed: Vec<T>,
    pub quarantined: Vec<(T, F)>,
    pub remaining: Vec<T>,
    /// Items held back (neither landed nor quarantined) because a dependency failed this round.
    pub deferred: Vec<T>,
    pub verify_calls: usize,
    pub scope_quarantines: usize,
    pub tree: BisectNode,
}

/// Optional batch-partition decision returned by a scope-guided advisor on batch failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BisectDecision<T, F> {
    /// Fall back to standard Binary/Linear/None splitting.
    Default,
    /// Split into explicit `(left, right)` sub-batches (lands `left` before verifying `right`).
    Split(Vec<T>, Vec<T>),
    /// Quarantine independent sole culprit(s) directly while still verifying & landing `rest`.
    QuarantineAndTestRest {
        quarantined: Vec<(T, F)>,
        rest: Vec<T>,
    },
}

/// Pure recursive bisect mirroring `formal/lean/MergeQueue.lean` (`GitMq.bisect`).
///
/// Crucially, when a batch fails and splits into `left` and `right`, `left` is
/// tested and any passing items in `left` are LANDED (updating the target base)
/// BEFORE `right` is tested. This guarantees target-green safety even under
/// non-monotonic pairwise semantic conflicts (`ok([A])=true, ok([B])=true, ok([A,B])=false`).
pub fn run_bisect<T, F, LabelFn, CheckFn>(
    batch: &[T],
    mode: BisectMode,
    label: &LabelFn,
    check_and_land: &mut CheckFn,
) -> BisectOutcome<T, F>
where
    T: Clone,
    LabelFn: Fn(&T) -> String,
    CheckFn: FnMut(&[T]) -> BatchCheck<F>,
{
    run_bisect_with_plan(batch, mode, label, check_and_land, &mut |_, _| {
        BisectDecision::Default
    })
}

/// Recursive bisect with an optional scope-guided failure-partition advisor.
pub fn run_bisect_with_plan<T, F, LabelFn, CheckFn, AdviseFn>(
    batch: &[T],
    mode: BisectMode,
    label: &LabelFn,
    check_and_land: &mut CheckFn,
    advise_split: &mut AdviseFn,
) -> BisectOutcome<T, F>
where
    T: Clone,
    LabelFn: Fn(&T) -> String,
    CheckFn: FnMut(&[T]) -> BatchCheck<F>,
    AdviseFn: FnMut(&[T], &F) -> BisectDecision<T, F>,
{
    let labels: Vec<String> = batch.iter().map(label).collect();
    if batch.is_empty() {
        return BisectOutcome {
            landed: Vec::new(),
            quarantined: Vec::new(),
            remaining: Vec::new(),
            deferred: Vec::new(),
            verify_calls: 0,
            scope_quarantines: 0,
            tree: BisectNode {
                items: labels,
                outcome: "empty".into(),
                children: Vec::new(),
            },
        };
    }

    match check_and_land(batch) {
        BatchCheck::PassedAndLanded => BisectOutcome {
            landed: batch.to_vec(),
            quarantined: Vec::new(),
            remaining: Vec::new(),
            deferred: Vec::new(),
            verify_calls: 1,
            scope_quarantines: 0,
            tree: BisectNode {
                items: labels,
                outcome: "landed".into(),
                children: Vec::new(),
            },
        },
        BatchCheck::Aborted => BisectOutcome {
            landed: Vec::new(),
            quarantined: Vec::new(),
            remaining: batch.to_vec(),
            deferred: Vec::new(),
            verify_calls: 1,
            scope_quarantines: 0,
            tree: BisectNode {
                items: labels,
                outcome: "aborted".into(),
                children: Vec::new(),
            },
        },
        BatchCheck::Deferred => {
            if batch.len() == 1 {
                return BisectOutcome {
                    landed: Vec::new(),
                    quarantined: Vec::new(),
                    remaining: Vec::new(),
                    deferred: batch.to_vec(),
                    verify_calls: 0,
                    scope_quarantines: 0,
                    tree: BisectNode {
                        items: labels,
                        outcome: "deferred".into(),
                        children: Vec::new(),
                    },
                };
            }
            let split_idx = match mode {
                BisectMode::Linear => 1,
                _ => batch.len() / 2,
            };
            let (left, right) = batch.split_at(split_idx);
            let left_res = run_bisect_with_plan(left, mode, label, check_and_land, advise_split);
            if !left_res.remaining.is_empty() {
                let mut remaining = left_res.remaining;
                remaining.extend_from_slice(right);
                return BisectOutcome {
                    landed: left_res.landed,
                    quarantined: left_res.quarantined,
                    remaining,
                    deferred: left_res.deferred,
                    verify_calls: left_res.verify_calls,
                    scope_quarantines: left_res.scope_quarantines,
                    tree: BisectNode {
                        items: labels,
                        outcome: "split_aborted".into(),
                        children: vec![left_res.tree],
                    },
                };
            }
            let right_res = run_bisect_with_plan(right, mode, label, check_and_land, advise_split);
            let mut landed = left_res.landed;
            landed.extend(right_res.landed);
            let mut quarantined = left_res.quarantined;
            quarantined.extend(right_res.quarantined);
            let mut deferred = left_res.deferred;
            deferred.extend(right_res.deferred);
            BisectOutcome {
                landed,
                quarantined,
                remaining: right_res.remaining,
                deferred,
                verify_calls: left_res.verify_calls + right_res.verify_calls,
                scope_quarantines: left_res.scope_quarantines + right_res.scope_quarantines,
                tree: BisectNode {
                    items: labels,
                    outcome: "deferred_split".into(),
                    children: vec![left_res.tree, right_res.tree],
                },
            }
        }
        BatchCheck::Failed(fail) => {
            if batch.len() == 1 {
                return BisectOutcome {
                    landed: Vec::new(),
                    quarantined: vec![(batch[0].clone(), fail)],
                    remaining: Vec::new(),
                    deferred: Vec::new(),
                    verify_calls: 1,
                    scope_quarantines: 0,
                    tree: BisectNode {
                        items: labels,
                        outcome: "quarantined".into(),
                        children: Vec::new(),
                    },
                };
            }

            if mode == BisectMode::None {
                return BisectOutcome {
                    landed: Vec::new(),
                    quarantined: Vec::new(),
                    remaining: batch.to_vec(),
                    deferred: Vec::new(),
                    verify_calls: 1,
                    scope_quarantines: 0,
                    tree: BisectNode {
                        items: labels,
                        outcome: "failed_no_bisect".into(),
                        children: Vec::new(),
                    },
                };
            }

            let (left, right) = match advise_split(batch, &fail) {
                BisectDecision::QuarantineAndTestRest {
                    mut quarantined,
                    rest,
                } => {
                    let rest_res = run_bisect_with_plan(
                        &rest,
                        mode,
                        label,
                        check_and_land,
                        advise_split,
                    );
                    let q_labels: Vec<String> = quarantined.iter().map(|(it, _)| label(it)).collect();
                    let q_node = BisectNode {
                        items: q_labels,
                        outcome: "scope_quarantined".into(),
                        children: Vec::new(),
                    };
                    let q_count = quarantined.len();
                    quarantined.extend(rest_res.quarantined);
                    return BisectOutcome {
                        landed: rest_res.landed,
                        quarantined,
                        remaining: rest_res.remaining,
                        deferred: rest_res.deferred,
                        verify_calls: 1 + rest_res.verify_calls,
                        scope_quarantines: q_count + rest_res.scope_quarantines,
                        tree: BisectNode {
                            items: labels,
                            outcome: "scope_partitioned".into(),
                            children: vec![q_node, rest_res.tree],
                        },
                    };
                }
                BisectDecision::Split(l, r) if !l.is_empty() && !r.is_empty() => (l, r),
                _ => {
                    let split_idx = match mode {
                        BisectMode::Binary => batch.len() / 2,
                        BisectMode::Linear => 1,
                        BisectMode::None => unreachable!(),
                    };
                    let (l, r) = batch.split_at(split_idx);
                    (l.to_vec(), r.to_vec())
                }
            };

            let left_res =
                run_bisect_with_plan(&left, mode, label, check_and_land, advise_split);

            if !left_res.remaining.is_empty() {
                let mut remaining = left_res.remaining;
                remaining.extend(right);
                return BisectOutcome {
                    landed: left_res.landed,
                    quarantined: left_res.quarantined,
                    remaining,
                    deferred: left_res.deferred,
                    verify_calls: 1 + left_res.verify_calls,
                    scope_quarantines: left_res.scope_quarantines,
                    tree: BisectNode {
                        items: labels,
                        outcome: "split_aborted".into(),
                        children: vec![left_res.tree],
                    },
                };
            }

            // Right half runs on the updated base (including everything landed from left!).
            let right_res =
                run_bisect_with_plan(&right, mode, label, check_and_land, advise_split);

            let mut landed = left_res.landed;
            landed.extend(right_res.landed);
            let mut quarantined = left_res.quarantined;
            quarantined.extend(right_res.quarantined);
            let mut deferred = left_res.deferred;
            deferred.extend(right_res.deferred);

            BisectOutcome {
                landed,
                quarantined,
                remaining: right_res.remaining,
                deferred,
                verify_calls: 1 + left_res.verify_calls + right_res.verify_calls,
                scope_quarantines: left_res.scope_quarantines + right_res.scope_quarantines,
                tree: BisectNode {
                    items: labels,
                    outcome: "bisected".into(),
                    children: vec![left_res.tree, right_res.tree],
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passing_batch_takes_one_call() {
        let batch = vec!["a", "b", "c", "d"];
        let res = run_bisect(&batch, BisectMode::Binary, &|s| (*s).to_string(), &mut |_| {
            BatchCheck::<()>::PassedAndLanded
        });
        assert_eq!(res.landed, batch);
        assert!(res.quarantined.is_empty());
        assert_eq!(res.verify_calls, 1);
    }

    #[test]
    fn isolates_single_poison_and_respects_call_bound() {
        let batch = vec!["a", "b", "poison", "d"];
        let res = run_bisect(&batch, BisectMode::Binary, &|s| (*s).to_string(), &mut |sub| {
            if sub.contains(&"poison") {
                BatchCheck::Failed("poison failed")
            } else {
                BatchCheck::PassedAndLanded
            }
        });
        assert_eq!(res.landed, vec!["a", "b", "d"]);
        assert_eq!(res.quarantined, vec![("poison", "poison failed")]);
        assert!(res.verify_calls < 2 * batch.len());
    }

    #[test]
    fn semantic_conflict_keeps_target_green() {
        // Non-monotonic oracle: A passes alone, B passes alone, A+B fails together.
        let mut base: Vec<&str> = Vec::new();
        let batch = vec!["A", "B"];
        let res = run_bisect(&batch, BisectMode::Binary, &|s| (*s).to_string(), &mut |sub| {
            let mut combined = base.clone();
            combined.extend_from_slice(sub);
            let ok = !(combined.contains(&"A") && combined.contains(&"B"));
            if ok {
                base = combined;
                BatchCheck::PassedAndLanded
            } else {
                BatchCheck::Failed("semantic_conflict")
            }
        });
        assert_eq!(res.landed, vec!["A"]);
        assert_eq!(res.quarantined, vec![("B", "semantic_conflict")]);
        assert_eq!(base, vec!["A"]);
        assert_eq!(res.verify_calls, 3);
    }

    #[test]
    fn scope_guided_quarantine_isolates_independent_culprit_in_two_calls() {
        let batch = vec!["site", "audio", "poison"];
        let res = run_bisect_with_plan(
            &batch,
            BisectMode::Binary,
            &|s| (*s).to_string(),
            &mut |sub| {
                if sub.contains(&"poison") {
                    BatchCheck::Failed("bad_target")
                } else {
                    BatchCheck::PassedAndLanded
                }
            },
            &mut |sub, _fail| {
                if sub.len() == 3 && sub.contains(&"poison") {
                    BisectDecision::QuarantineAndTestRest {
                        quarantined: vec![("poison", "bad_target")],
                        rest: vec!["site", "audio"],
                    }
                } else {
                    BisectDecision::Default
                }
            },
        );
        assert_eq!(res.landed, vec!["site", "audio"]);
        assert_eq!(res.quarantined, vec![("poison", "bad_target")]);
        assert_eq!(res.verify_calls, 2);
        assert_eq!(res.scope_quarantines, 1);
        assert_eq!(res.tree.outcome, "scope_partitioned");
    }

    #[test]
    fn scope_guided_split_preserves_target_green_on_semantic_conflict() {
        let mut base: Vec<&str> = Vec::new();
        let batch = vec!["innocent", "s1", "s2"];
        let res = run_bisect_with_plan(
            &batch,
            BisectMode::Binary,
            &|s| (*s).to_string(),
            &mut |sub| {
                let mut combined = base.clone();
                combined.extend_from_slice(sub);
                // s1 passes alone, s2 breaks against s1.
                let ok = !(combined.contains(&"s1") && combined.contains(&"s2"));
                if ok {
                    base = combined;
                    BatchCheck::PassedAndLanded
                } else {
                    BatchCheck::Failed("s_target")
                }
            },
            &mut |sub, _| {
                if sub.len() == 3 {
                    BisectDecision::Split(vec!["innocent"], vec!["s1", "s2"])
                } else {
                    BisectDecision::Default
                }
            },
        );
        assert_eq!(res.landed, vec!["innocent", "s1"]);
        assert_eq!(res.quarantined, vec![("s2", "s_target")]);
        assert_eq!(base, vec!["innocent", "s1"]);
    }

    #[test]
    fn deferred_dependents_hold_while_siblings_keep_landing() {
        // P fails; C depends on P (deferred once P is quarantined); U, V are unrelated and land.
        let mut quarantined: Vec<&str> = Vec::new();
        let batch = vec!["P", "C", "U", "V"];
        let res = run_bisect(&batch, BisectMode::Binary, &|s| (*s).to_string(), &mut |sub: &[&str]| {
            if sub.contains(&"C") && (quarantined.contains(&"P") || !sub.contains(&"P")) {
                return BatchCheck::Deferred;
            }
            if sub.contains(&"P") {
                if sub.len() == 1 {
                    quarantined.push("P");
                }
                BatchCheck::Failed("p_broken")
            } else {
                BatchCheck::PassedAndLanded
            }
        });
        assert_eq!(res.quarantined, vec![("P", "p_broken")]);
        assert_eq!(res.deferred, vec!["C"]);
        assert_eq!(res.landed, vec!["U", "V"]);
        assert!(res.remaining.is_empty());
    }
}
