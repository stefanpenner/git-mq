use std::collections::{HashMap, HashSet};

use crate::config::BridgeConfig;
use crate::model::{
    BridgeState, CheckRunUpdate, CheckState, PullRequest, ReviewDecision, TrackedPr,
};
use git_mq::core::state::{ItemState, QueueState};

pub const STICKY_COMMENT_MARKER: &str = "<!-- git-mq-card -->";

/// Side-effectful action emitted by pure `decide_actions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BridgeAction {
    PostCheck {
        pr_number: u64,
        sha: String,
        update: CheckRunUpdate,
    },
    EnqueuePr {
        pr_number: u64,
        head_sha: String,
        after_pr: Option<u64>,
        replaces_item: Option<String>,
        owner: String,
    },
    CancelPr {
        pr_number: u64,
        item_id: String,
    },
    PostFailureCard {
        pr_number: u64,
        card_markdown: String,
    },
    DisableAutoMerge {
        pr_number: u64,
        node_id: String,
    },
    RetargetBase {
        pr_number: u64,
        new_base: String,
    },
}

/// Format the sticky `<= 2 KB` failure card PR comment.
pub fn format_failure_card_comment(item_id: &str, card_json: &str) -> String {
    let trimmed = card_json.trim();
    format!(
        "{STICKY_COMMENT_MARKER}\n### `git-mq` quarantined `{item_id}`\n\nAuto-merge was disabled so it will not loop. Fix locally and push an update (or re-enable auto-merge after resolving).\n\n```json\n{trimmed}\n```\n"
    )
}

fn is_eligible(pr: &PullRequest, cfg: &BridgeConfig) -> bool {
    if pr.is_draft || pr.review_decision != ReviewDecision::Approved {
        return false;
    }
    if pr.is_fork && !cfg.allow_fork_prs {
        return false;
    }
    if cfg.require_auto_merge {
        let Some(ref am) = pr.auto_merge else {
            return false;
        };
        if !am.enabled_by_permission.can_enqueue() {
            return false;
        }
        if !cfg.allowed_enablers.is_empty()
            && !cfg
                .allowed_enablers
                .iter()
                .any(|u| u.eq_ignore_ascii_case(&am.enabled_by))
        {
            return false;
        }
    }
    true
}

fn needs_check_update(tracked: Option<&TrackedPr>, sha: &str, desired: CheckState) -> bool {
    match tracked {
        Some(t) => t.last_check_sha.as_deref() != Some(sha) || t.last_check_state != Some(desired),
        None => true,
    }
}

fn pending_check(cfg: &BridgeConfig) -> CheckRunUpdate {
    CheckRunUpdate {
        check_name: cfg.check_name.clone(),
        state: CheckState::Queued,
        title: "Waiting for approval + Enable auto-merge".into(),
        summary: "Required check stays pending while open; approve PR and click Enable auto-merge to enqueue.".into(),
    }
}

/// Topologically sort enqueue actions so stacked parents always precede children.
fn order_parent_first(enqueue_prs: Vec<PullRequest>, open_by_head: &HashMap<&str, u64>) -> Vec<PullRequest> {
    let mut pending: HashMap<u64, PullRequest> =
        enqueue_prs.into_iter().map(|p| (p.number, p)).collect();
    let mut visited: HashSet<u64> = HashSet::new();
    let mut ordered = Vec::with_capacity(pending.len());

    fn visit(
        num: u64,
        pending: &mut HashMap<u64, PullRequest>,
        open_by_head: &HashMap<&str, u64>,
        visited: &mut HashSet<u64>,
        ordered: &mut Vec<PullRequest>,
    ) {
        if !visited.insert(num) {
            return;
        }
        if let Some(parent_num) = pending
            .get(&num)
            .and_then(|p| open_by_head.get(p.base_ref.as_str()).copied())
        {
            if parent_num != num && pending.contains_key(&parent_num) {
                visit(parent_num, pending, open_by_head, visited, ordered);
            }
        }
        if let Some(pr) = pending.remove(&num) {
            ordered.push(pr);
        }
    }

    let mut keys: Vec<u64> = pending.keys().copied().collect();
    keys.sort_unstable();
    for k in keys {
        visit(k, &mut pending, open_by_head, &mut visited, &mut ordered);
    }
    ordered
}

/// Pure decision function mapping `(GitHub PRs, QueueState, BridgeState)` to idempotent actions.
///
/// Golden invariant: an open PR never receives `CheckState::Success`. `Success` is only emitted
/// after `git-mq` has already landed `main` (which closes the PR natively as Merged on GitHub).
pub fn decide_actions(
    prs: &[PullRequest],
    mq_state: &QueueState,
    failure_cards: &HashMap<String, String>,
    tracked: &BridgeState,
    cfg: &BridgeConfig,
) -> Vec<BridgeAction> {
    let mut actions = Vec::new();
    let by_id: HashMap<&str, &git_mq::core::state::QueueItem> = mq_state
        .items
        .iter()
        .map(|i| (i.id.as_str(), i))
        .collect();
    let open_by_num: HashMap<u64, &PullRequest> = prs.iter().map(|p| (p.number, p)).collect();
    let open_by_head: HashMap<&str, u64> =
        prs.iter().map(|p| (p.head_ref.as_str(), p.number)).collect();

    // 1. Settle previously tracked PRs whose items reached terminal outcomes in git-mq.
    for t in tracked.prs.values() {
        let Some(ref item_id) = t.item_id else {
            continue;
        };
        let Some(item) = by_id.get(item_id.as_str()) else {
            continue;
        };
        match &item.state {
            ItemState::Landed => {
                // Only after main has landed do we post CheckState::Success on the landed head SHA.
                if needs_check_update(Some(t), &t.head_sha, CheckState::Success) {
                    actions.push(BridgeAction::PostCheck {
                        pr_number: t.pr_number,
                        sha: t.head_sha.clone(),
                        update: CheckRunUpdate {
                            check_name: cfg.check_name.clone(),
                            state: CheckState::Success,
                            title: format!("Landed via {item_id}"),
                            summary: item
                                .landed_sha
                                .as_deref()
                                .map(|s| format!("Merged onto `{}` as `{s}`.", cfg.target_branch))
                                .unwrap_or_else(|| "Landed cleanly.".into()),
                        },
                    });
                }
                // Retarget open stacked child PRs from this landed PR's branch back to target_branch.
                for child in prs {
                    if child.number != t.pr_number && child.base_ref == t.head_ref {
                        actions.push(BridgeAction::RetargetBase {
                            pr_number: child.number,
                            new_base: cfg.target_branch.clone(),
                        });
                    }
                }
            }
            ItemState::Quarantined(_) => {
                // Quarantined failure on current head SHA of an open PR: post failure check, sticky
                // <=2 KB card comment, and disable auto-merge once for this SHA.
                if let Some(pr) = open_by_num.get(&t.pr_number) {
                    if pr.head_sha == t.head_sha {
                        if needs_check_update(Some(t), &t.head_sha, CheckState::Failure) {
                            let summary = item
                                .failure_summary
                                .clone()
                                .unwrap_or_else(|| "Verification failed; see <= 2 KB failure card.".into());
                            actions.push(BridgeAction::PostCheck {
                                pr_number: pr.number,
                                sha: pr.head_sha.clone(),
                                update: CheckRunUpdate {
                                    check_name: cfg.check_name.clone(),
                                    state: CheckState::Failure,
                                    title: format!("Quarantined: {item_id}"),
                                    summary,
                                },
                            });
                            let card = failure_cards
                                .get(item_id.as_str())
                                .cloned()
                                .unwrap_or_else(|| {
                                    serde_json::json!({
                                        "item_id": item_id,
                                        "summary": item.failure_summary,
                                        "repro_cmd": item.repro_cmd,
                                    })
                                    .to_string()
                                });
                            actions.push(BridgeAction::PostFailureCard {
                                pr_number: pr.number,
                                card_markdown: format_failure_card_comment(item_id, &card),
                            });
                        }
                        if pr.auto_merge.is_some() {
                            actions.push(BridgeAction::DisableAutoMerge {
                                pr_number: pr.number,
                                node_id: pr.node_id.clone(),
                            });
                        }
                    }
                }
            }
            ItemState::Queued => {
                if !open_by_num.contains_key(&t.pr_number) {
                    actions.push(BridgeAction::CancelPr {
                        pr_number: t.pr_number,
                        item_id: item.id.clone(),
                    });
                }
            }
            ItemState::Testing => {}
        }
    }

    // 2. Reconcile open PRs (cancel deactivated items, hold pending checks, enqueue eligible ones).
    let mut to_enqueue = Vec::new();
    for pr in prs {
        let tr = tracked.prs.get(&pr.number);
        let tracked_item = tr
            .and_then(|t| t.item_id.as_deref())
            .and_then(|id| by_id.get(id).copied());
        let same_sha = tr.is_some_and(|t| t.head_sha == pr.head_sha);

        if let (Some(t), Some(item)) = (tr, tracked_item) {
            if same_sha {
                match &item.state {
                    ItemState::Queued => {
                        if !is_eligible(pr, cfg) && cfg.cancel_on_disable {
                            actions.push(BridgeAction::CancelPr {
                                pr_number: pr.number,
                                item_id: item.id.clone(),
                            });
                            actions.push(BridgeAction::PostCheck {
                                pr_number: pr.number,
                                sha: pr.head_sha.clone(),
                                update: pending_check(cfg),
                            });
                            continue;
                        }
                        // Still queued & eligible: ensure check is InProgress.
                        if needs_check_update(Some(t), &pr.head_sha, CheckState::InProgress) {
                            actions.push(BridgeAction::PostCheck {
                                pr_number: pr.number,
                                sha: pr.head_sha.clone(),
                                update: CheckRunUpdate {
                                    check_name: cfg.check_name.clone(),
                                    state: CheckState::InProgress,
                                    title: format!("Queued as {}", item.id),
                                    summary: "Speculative verification scheduled in git-mq.".into(),
                                },
                            });
                        }
                        continue;
                    }
                    ItemState::Testing => {
                        if needs_check_update(Some(t), &pr.head_sha, CheckState::InProgress) {
                            actions.push(BridgeAction::PostCheck {
                                pr_number: pr.number,
                                sha: pr.head_sha.clone(),
                                update: CheckRunUpdate {
                                    check_name: cfg.check_name.clone(),
                                    state: CheckState::InProgress,
                                    title: format!("Testing as {}", item.id),
                                    summary: "Executing git-mq verification gates.".into(),
                                },
                            });
                        }
                        continue;
                    }
                    ItemState::Quarantined(reason) => {
                        if !matches!(reason, git_mq::core::state::QuarantineReason::Cancelled) {
                            // Do not re-enqueue the exact same failing SHA; wait for new push.
                            continue;
                        }
                        // Cancelled item on same SHA may be re-queued if re-enabled.
                    }
                    ItemState::Landed => {
                        continue;
                    }
                }
            } else if matches!(item.state, ItemState::Queued) {
                // PR pushed a new head SHA while old SHA was queued: old will be replaced if eligible,
                // or cancelled if not eligible.
                if !is_eligible(pr, cfg) {
                    actions.push(BridgeAction::CancelPr {
                        pr_number: pr.number,
                        item_id: item.id.clone(),
                    });
                }
            }
        }

        if is_eligible(pr, cfg) {
            to_enqueue.push(pr.clone());
        } else if needs_check_update(tr, &pr.head_sha, CheckState::Queued) {
            actions.push(BridgeAction::PostCheck {
                pr_number: pr.number,
                sha: pr.head_sha.clone(),
                update: pending_check(cfg),
            });
        }
    }

    for pr in order_parent_first(to_enqueue, &open_by_head) {
        let tr = tracked.prs.get(&pr.number);
        let replaces_item = tr.and_then(|t| {
            t.item_id.as_ref().filter(|id| {
                by_id.get(id.as_str()).is_some_and(|it| {
                    matches!(it.state, ItemState::Queued | ItemState::Quarantined(_))
                })
            })
        })
        .cloned();
        let after_pr = open_by_head
            .get(pr.base_ref.as_str())
            .copied()
            .filter(|&p| p != pr.number);
        let owner = pr
            .auto_merge
            .as_ref()
            .map(|a| a.enabled_by.clone())
            .unwrap_or_else(|| "github".into());

        actions.push(BridgeAction::EnqueuePr {
            pr_number: pr.number,
            head_sha: pr.head_sha.clone(),
            after_pr,
            replaces_item,
            owner,
        });
        actions.push(BridgeAction::PostCheck {
            pr_number: pr.number,
            sha: pr.head_sha.clone(),
            update: CheckRunUpdate {
                check_name: cfg.check_name.clone(),
                state: CheckState::InProgress,
                title: format!("Queued PR #{}", pr.number),
                summary: "Fetched PR head and submitted to git-mq.".into(),
            },
        });
    }

    actions
}
