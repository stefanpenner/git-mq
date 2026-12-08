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
}

/// Complete result of running speculative batch + bisect on an input batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BisectOutcome<T, F> {
    pub landed: Vec<T>,
    pub quarantined: Vec<(T, F)>,
    pub remaining: Vec<T>,
    pub verify_calls: usize,
    pub tree: BisectNode,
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
    let labels: Vec<String> = batch.iter().map(label).collect();
    if batch.is_empty() {
        return BisectOutcome {
            landed: Vec::new(),
            quarantined: Vec::new(),
            remaining: Vec::new(),
            verify_calls: 0,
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
            verify_calls: 1,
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
            verify_calls: 1,
            tree: BisectNode {
                items: labels,
                outcome: "aborted".into(),
                children: Vec::new(),
            },
        },
        BatchCheck::Failed(fail) => {
            if batch.len() == 1 {
                return BisectOutcome {
                    landed: Vec::new(),
                    quarantined: vec![(batch[0].clone(), fail)],
                    remaining: Vec::new(),
                    verify_calls: 1,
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
                    verify_calls: 1,
                    tree: BisectNode {
                        items: labels,
                        outcome: "failed_no_bisect".into(),
                        children: Vec::new(),
                    },
                };
            }

            let split_idx = match mode {
                BisectMode::Binary => batch.len() / 2,
                BisectMode::Linear => 1,
                BisectMode::None => unreachable!(),
            };

            let (left, right) = batch.split_at(split_idx);
            let left_res = run_bisect(left, mode, label, check_and_land);

            if !left_res.remaining.is_empty() {
                let mut remaining = left_res.remaining;
                remaining.extend_from_slice(right);
                return BisectOutcome {
                    landed: left_res.landed,
                    quarantined: left_res.quarantined,
                    remaining,
                    verify_calls: 1 + left_res.verify_calls,
                    tree: BisectNode {
                        items: labels,
                        outcome: "split_aborted".into(),
                        children: vec![left_res.tree],
                    },
                };
            }

            // Right half runs on the updated base (including everything landed from left!).
            let right_res = run_bisect(right, mode, label, check_and_land);

            let mut landed = left_res.landed;
            landed.extend(right_res.landed);
            let mut quarantined = left_res.quarantined;
            quarantined.extend(right_res.quarantined);

            BisectOutcome {
                landed,
                quarantined,
                remaining: right_res.remaining,
                verify_calls: 1 + left_res.verify_calls + right_res.verify_calls,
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
}
