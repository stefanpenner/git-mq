use anyhow::{bail, Context, Result};
use git_mq::core::state::Priority;
use git_mq::engine::app::submit_with_side_effects;
use git_mq::engine::config::load_trusted_target_config;
use git_mq::engine::git::GitRepo;
use git_mq::engine::lock::MqPaths;
use git_mq::engine::queue::{cancel_item, SubmitOptions};
use git_mq::engine::store::{load_failures, load_state};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::config::BridgeConfig;
use crate::github::GitHubClient;
use crate::model::{BridgeState, CheckState, PullRequest, TrackedPr};
use crate::reconcile::{decide_actions, BridgeAction};

/// Summary returned by one `Bridge::reconcile_once()` pass.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReconcileReport {
    pub open_prs: usize,
    pub enqueued: Vec<u64>,
    pub cancelled: Vec<u64>,
    pub checks_posted: usize,
    pub failure_cards_posted: usize,
    pub auto_merges_disabled: Vec<u64>,
    pub bases_retargeted: Vec<u64>,
}

/// Stateful coordinator running idempotent GitHub <-> git-mq reconciliation passes.
pub struct Bridge<C: GitHubClient> {
    cfg: BridgeConfig,
    client: C,
}

impl<C: GitHubClient> Bridge<C> {
    pub fn new(cfg: BridgeConfig, client: C) -> Self {
        Self { cfg, client }
    }

    pub fn config(&self) -> &BridgeConfig {
        &self.cfg
    }

    pub fn client(&self) -> &C {
        &self.client
    }

    /// Run one full reconciliation pass across open PRs and `git-mq` queue state.
    /// Shared by `once`, `poll`, and `webhook` modes.
    pub fn reconcile_once(&self) -> Result<ReconcileReport> {
        let repo = GitRepo::discover(&self.cfg.repo_path)?;
        let paths = MqPaths::from_common_dir(repo.common_dir());
        paths.ensure_dirs()?;

        let (mq_cfg, _, _, detected_target) = load_trusted_target_config(&repo, false)
            .unwrap_or_else(|_| (Default::default(), git_mq::engine::config::ConfigSource::Defaults, None, self.cfg.target_branch.clone()));
        let mq_state = load_state(
            &paths,
            &repo,
            &detected_target,
            "",
            mq_cfg.queue.batch_size,
        );

        let state_path = paths.root.join("gh-bridge.json");
        let mut tracked = BridgeState::load(&state_path);
        let prs = self
            .client
            .list_open_prs(&self.cfg.owner, &self.cfg.repo)?;

        let mut failure_cards: HashMap<String, String> = HashMap::new();
        for f in load_failures(&paths).unwrap_or_default() {
            if let Ok(raw) = fs::read_to_string(paths.failure_path(&f.item_id)) {
                failure_cards.insert(f.item_id, raw);
            }
        }

        let actions = decide_actions(&prs, &mq_state, &failure_cards, &tracked, &self.cfg);
        let pr_by_num: HashMap<u64, &PullRequest> = prs.iter().map(|p| (p.number, p)).collect();
        let mut report = ReconcileReport {
            open_prs: prs.len(),
            ..Default::default()
        };

        for action in actions {
            match action {
                BridgeAction::EnqueuePr {
                    pr_number,
                    head_sha,
                    after_pr,
                    replaces_item,
                    owner,
                } => {
                    let local_ref = format!("refs/mq/pr/{pr_number}");
                    fetch_pr_head(
                        repo.root(),
                        &self.cfg.remote,
                        pr_number,
                        &local_ref,
                        &head_sha,
                    )?;
                    let after = after_pr
                        .and_then(|p| tracked.prs.get(&p))
                        .and_then(|t| t.item_id.clone())
                        .into_iter()
                        .collect();
                    let sub = submit_with_side_effects(
                        &repo,
                        &paths,
                        &SubmitOptions {
                            branch: Some(local_ref),
                            name: Some(format!("pr-{pr_number}")),
                            priority: Priority::Normal,
                            after,
                            replaces: replaces_item,
                            owner: Some(owner),
                            session: Some(format!("gh-pr-{pr_number}")),
                            task_id: None,
                            group: None,
                            local_only: false,
                            allow_dirty: true,
                            no_preflight: false,
                            author_family: None,
                            author_model: None,
                            register_watcher_pid: None,
                        },
                        false,
                    )?;
                    if let Some(pr) = pr_by_num.get(&pr_number) {
                        let entry = tracked.prs.entry(pr_number).or_insert_with(|| TrackedPr {
                            pr_number,
                            node_id: pr.node_id.clone(),
                            head_sha: pr.head_sha.clone(),
                            head_ref: pr.head_ref.clone(),
                            base_ref: pr.base_ref.clone(),
                            item_id: None,
                            last_check_state: None,
                            last_check_sha: None,
                        });
                        entry.node_id = pr.node_id.clone();
                        entry.head_sha = pr.head_sha.clone();
                        entry.head_ref = pr.head_ref.clone();
                        entry.base_ref = pr.base_ref.clone();
                        entry.item_id = Some(sub.item.id);
                    }
                    report.enqueued.push(pr_number);
                }
                BridgeAction::CancelPr { pr_number, item_id } => {
                    let _ = cancel_item(&repo, &paths, &item_id, false)?;
                    if let Some(t) = tracked.prs.get_mut(&pr_number) {
                        t.item_id = None;
                    }
                    report.cancelled.push(pr_number);
                }
                BridgeAction::PostCheck {
                    pr_number,
                    sha,
                    update,
                } => {
                    self.client.upsert_check_run(
                        &self.cfg.owner,
                        &self.cfg.repo,
                        &sha,
                        &update,
                    )?;
                    let entry = tracked.prs.entry(pr_number).or_insert_with(|| {
                        if let Some(pr) = pr_by_num.get(&pr_number) {
                            TrackedPr {
                                pr_number,
                                node_id: pr.node_id.clone(),
                                head_sha: pr.head_sha.clone(),
                                head_ref: pr.head_ref.clone(),
                                base_ref: pr.base_ref.clone(),
                                item_id: None,
                                last_check_state: None,
                                last_check_sha: None,
                            }
                        } else {
                            TrackedPr {
                                pr_number,
                                node_id: String::new(),
                                head_sha: sha.clone(),
                                head_ref: String::new(),
                                base_ref: String::new(),
                                item_id: None,
                                last_check_state: None,
                                last_check_sha: None,
                            }
                        }
                    });
                    if let Some(pr) = pr_by_num.get(&pr_number) {
                        entry.node_id = pr.node_id.clone();
                        entry.head_sha = pr.head_sha.clone();
                        entry.head_ref = pr.head_ref.clone();
                        entry.base_ref = pr.base_ref.clone();
                    }
                    entry.last_check_state = Some(update.state);
                    entry.last_check_sha = Some(sha);
                    report.checks_posted += 1;
                }
                BridgeAction::PostFailureCard {
                    pr_number,
                    card_markdown,
                } => {
                    self.client.upsert_sticky_comment(
                        &self.cfg.owner,
                        &self.cfg.repo,
                        pr_number,
                        &card_markdown,
                    )?;
                    report.failure_cards_posted += 1;
                }
                BridgeAction::DisableAutoMerge { pr_number, node_id } => {
                    self.client.disable_auto_merge(&node_id)?;
                    report.auto_merges_disabled.push(pr_number);
                }
                BridgeAction::RetargetBase {
                    pr_number,
                    new_base,
                } => {
                    self.client.retarget_pr_base(
                        &self.cfg.owner,
                        &self.cfg.repo,
                        pr_number,
                        &new_base,
                    )?;
                    report.bases_retargeted.push(pr_number);
                }
            }
        }

        // Prune closed PR entries once their check settled to Success (and not referenced by an open child).
        let open_nums: HashSet<u64> = prs.iter().map(|p| p.number).collect();
        let active_bases: HashSet<&str> = prs.iter().map(|p| p.base_ref.as_str()).collect();
        tracked.prs.retain(|num, t| {
            open_nums.contains(num)
                || (t.last_check_state != Some(CheckState::Success)
                    && t.item_id.is_some())
                || active_bases.contains(t.head_ref.as_str())
        });

        tracked.save(&state_path)?;
        Ok(report)
    }

    /// Poll GitHub on `cfg.poll_secs` until `stop` becomes true (behind-NAT / zero-webhook mode).
    pub fn run_poll_loop(&self, stop: &AtomicBool) -> Result<()> {
        let interval = Duration::from_secs(self.cfg.poll_secs.max(1));
        while !stop.load(Ordering::Relaxed) {
            if let Err(err) = self.reconcile_once() {
                eprintln!("git-mq-github reconcile error: {err:#}");
            }
            let steps = 10;
            let step_dur = interval / steps;
            for _ in 0..steps {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                std::thread::sleep(step_dur);
            }
        }
        Ok(())
    }
}

/// Fetch `refs/pull/<N>/head` from `remote` into `local_ref` and verify the resolved SHA matches
/// `expected_sha` (fail-closed TOCTOU guard against force-push between GraphQL read and fetch).
fn fetch_pr_head(
    repo_root: &Path,
    remote: &str,
    pr_number: u64,
    local_ref: &str,
    expected_sha: &str,
) -> Result<()> {
    let refspec = format!("+refs/pull/{pr_number}/head:{local_ref}");
    let out = Command::new("git")
        .current_dir(repo_root)
        .args(["fetch", "--no-tags", remote, &refspec])
        .output()
        .with_context(|| format!("failed running git fetch for PR #{pr_number}"))?;
    if !out.status.success() {
        bail!(
            "git fetch {remote} {refspec} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let resolved = GitRepo::run_git(repo_root, &["rev-parse", local_ref])?;
    let actual = resolved.trim();
    if actual != expected_sha {
        bail!(
            "PR #{pr_number} moved concurrently during fetch (expected {expected_sha}, got {actual})"
        );
    }
    Ok(())
}
