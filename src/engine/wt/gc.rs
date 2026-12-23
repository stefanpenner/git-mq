use anyhow::{anyhow, bail, Result};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use crate::core::failure::{FailureReport, CARD_KIND_ABANDONED_WORKTREE};
use crate::core::state::{EventRecord, ItemState, QuarantineReason, QueueItem};
use crate::engine::config::{load_trusted_target_config, MqConfig};
use crate::engine::git::{GitRepo, LinkedWorktreeInfo};
use crate::engine::lock::{write_atomic, MqPaths, StateLock};
use crate::engine::metrics::now_unix;
use crate::engine::proc::is_pid_alive;
use crate::engine::store::{append_event, load_state};
use crate::engine::sync::{latest_target_sha, run_hook_envs};
use crate::engine::wt::lease::{
    base_ref_name, canonicalize_best_effort, find_lease_by_worktree, live_dependents,
    load_all_leases_unlocked, read_lease_unlocked, sanitize_lease_name, save_lease_unlocked,
    wt_card_id,
};
use crate::engine::wt::pool::{
    is_internal_or_root_worktree, is_pool_slot_path, is_protected_worktree,
    is_worktree_recently_modified, lease_has_own_unlanded_commits,
    reap_or_park_worktree_and_refs, unique_lease_name,
};
use crate::engine::wt::{AdoptScanReport, LeaseState, WorktreeLease, ACTIVE_WORKTREE_GRACE_SECS};
#[cfg(test)]
use crate::engine::wt::lease::{matches_card_or_lease, would_introduce_cycle};
#[cfg(test)]
use crate::engine::wt::ops::format_dag_human;
#[cfg(test)]
use crate::engine::wt::{DagNode, DagReport};

/// `git mq wt adopt [path]` (single linked worktree in-place -> `Active`).
pub fn wt_adopt_single(
    repo: &GitRepo,
    paths: &MqPaths,
    path_arg: Option<&Path>,
    owner_opt: Option<&str>,
    session_opt: Option<&str>,
) -> Result<WorktreeLease> {
    paths.ensure_dirs()?;
    let (cfg, _, remote, target_branch) = load_trusted_target_config(repo, false)?;
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    let main_root = repo.main_root();

    let raw_target = match path_arg {
        Some(p) if p.is_absolute() => p.to_path_buf(),
        Some(p) => std::env::current_dir()?.join(p),
        None => repo.root().to_path_buf(),
    };
    let target_canon = canonicalize_best_effort(&raw_target);
    if !target_canon.exists() {
        bail!("worktree path '{}' does not exist", target_canon.display());
    }
    if is_internal_or_root_worktree(&target_canon, &main_root, paths, &cfg) {
        bail!(
            "cannot adopt main repository root or internal MQ worktree '{}'",
            target_canon.display()
        );
    }

    let worktrees = repo.list_worktrees()?;
    let wt_info = worktrees
        .iter()
        .find(|w| canonicalize_best_effort(&w.path) == target_canon)
        .ok_or_else(|| {
            anyhow!(
                "'{}' is not a registered linked git worktree",
                target_canon.display()
            )
        })?;

    if let Some(existing) = find_lease_by_worktree(paths, &target_canon) {
        bail!(
            "worktree '{}' is already managed as lease '{}' (state={})",
            target_canon.display(),
            existing.name,
            existing.state.as_str()
        );
    }

    let existing_leases = load_all_leases_unlocked(paths);
    let base_name = target_canon
        .file_name()
        .and_then(|s| s.to_str())
        .map(sanitize_lease_name)
        .unwrap_or_else(|| "wt".into());
    let name = unique_lease_name(&existing_leases, &base_name);

    let head = GitRepo::run_git(&target_canon, &["rev-parse", "--verify", "HEAD"])
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| wt_info.head.clone());
    let base_sha = if !target_sha.is_empty() && !head.is_empty() {
        repo.merge_base(&target_sha, &head)
            .unwrap_or_else(|| target_sha.clone())
    } else {
        head
    };
    repo.update_local_ref(&base_ref_name(&name), &base_sha)?;

    let branch = wt_info
        .branch
        .clone()
        .unwrap_or_else(|| "HEAD".into());
    let now = now_unix();
    let ttl = cfg.worktrees.default_ttl_secs.max(1);
    let owner = owner_opt
        .map(str::to_string)
        .or_else(|| std::env::var("MQ_OWNER").ok().filter(|v| !v.trim().is_empty()))
        .unwrap_or_else(|| "agent".into());
    let session = session_opt
        .map(str::to_string)
        .or_else(|| std::env::var("MQ_SESSION").ok().filter(|v| !v.trim().is_empty()));

    let lease = WorktreeLease {
        name,
        path: target_canon.display().to_string(),
        branch,
        state: LeaseState::Active,
        landed: false,
        archived: false,
        from: Vec::new(),
        deps: Vec::new(),
        locks: Vec::new(),
        owner: Some(owner),
        session: session.clone(),
        origin_session: session,
        pid: None,
        created_at: now,
        updated_at: now,
        expires_at: now.saturating_add(ttl),
        submitted_item_id: None,
        submitted_sha: None,
        failure_id: None,
        archive_ref: None,
        slot: None,
        alias_path: None,
        meta: Default::default(),
    };

    let _lock = StateLock::acquire_blocking(paths)?;
    save_lease_unlocked(paths, &lease)?;
    Ok(lease)
}

/// `git mq wt adopt --scan`
pub fn wt_adopt_scan(repo: &GitRepo, paths: &MqPaths) -> Result<AdoptScanReport> {
    paths.ensure_dirs()?;
    let (cfg, _, remote, target_branch) = load_trusted_target_config(repo, false)?;
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    let main_root = repo.main_root();

    let mut pruned = Vec::new();
    let mut reaped = Vec::new();
    let mut adopted_claimable = Vec::new();
    let mut skipped = Vec::new();

    // Prune missing/stale worktree admin entries FIRST so we never inspect or adopt phantom paths.
    let pre_worktrees: Vec<LinkedWorktreeInfo> = repo.list_worktrees()?;
    let _ = GitRepo::run_git(&main_root, &["worktree", "prune", "--expire", "now"]);
    let worktrees: Vec<LinkedWorktreeInfo> = repo.list_worktrees()?;
    let live_wt_paths: HashSet<PathBuf> = worktrees.iter().map(|w| w.path.clone()).collect();
    for wt in &pre_worktrees {
        if !is_internal_or_root_worktree(&wt.path, &main_root, paths, &cfg)
            && !live_wt_paths.contains(&wt.path)
        {
            pruned.push(wt.path.display().to_string());
        }
    }

    let state = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
    let active_queue_shas: HashSet<String> = state
        .items
        .iter()
        .filter(|i| matches!(i.state, ItemState::Queued | ItemState::Testing))
        .map(|i| i.sha.clone())
        .collect();

    let mut existing_leases = load_all_leases_unlocked(paths);
    let managed_paths: HashSet<PathBuf> = existing_leases
        .iter()
        .filter(|l| matches!(l.state, LeaseState::Active | LeaseState::Submitted | LeaseState::Claimable))
        .map(|l| canonicalize_best_effort(Path::new(&l.path)))
        .collect();

    for wt in worktrees {
        let wt_display = wt.path.display().to_string();
        if is_internal_or_root_worktree(&wt.path, &main_root, paths, &cfg) {
            continue;
        }
        // Never reap or adopt any worktree that is missing on disk or still marked prunable
        // (e.g. a locked worktree whose directory was deleted).
        if wt.prunable || !wt.path.exists() {
            skipped.push(wt_display);
            continue;
        }
        if is_protected_worktree(&wt.path, &main_root, &cfg.worktrees.protect) {
            skipped.push(wt_display);
            continue;
        }
        let canon = canonicalize_best_effort(&wt.path);
        if !canon.exists() || !canon.join(".git").exists() {
            skipped.push(wt_display);
            continue;
        }
        if managed_paths.contains(&canon) {
            skipped.push(wt_display);
            continue;
        }

        let head = GitRepo::run_git(&canon, &["rev-parse", "--verify", "HEAD"])
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|_| wt.head.clone());
        // Protect active unmanaged workers: skip any worktree whose HEAD is currently Queued or
        // Testing in state.json, or whose git index/HEAD was modified within the last 5 minutes.
        if (!head.is_empty() && active_queue_shas.contains(&head))
            || is_worktree_recently_modified(&canon, ACTIVE_WORKTREE_GRACE_SECS)
        {
            skipped.push(wt_display);
            continue;
        }

        let clean = GitRepo::is_worktree_clean_at(&canon).unwrap_or(false);
        let unlanded = GitRepo::has_unlanded_commits_at(&canon, &target_sha);
        if is_pool_slot_path(&canon, &main_root, &cfg) && clean && !unlanded {
            skipped.push(wt_display);
            continue;
        }
        if clean && !unlanded {
            let wt_str = canon.to_str().unwrap_or(&wt_display);
            let _ = GitRepo::run_git(&main_root, &["worktree", "remove", "--force", wt_str]);
            if canon.exists() {
                let _ = fs::remove_dir_all(&canon);
            }
            let base_name = canon
                .file_name()
                .and_then(|s| s.to_str())
                .map(sanitize_lease_name)
                .unwrap_or_else(|| "wt".into());
            fire_on_prune(&cfg, &main_root, &canon.display().to_string(), &base_name, "landed_clean");
            reaped.push(canon.display().to_string());
            continue;
        }

        // Case 3: Dirty OR has unlanded commits -> adopt into Claimable + write <=2 KB card!
        let base_name = canon
            .file_name()
            .and_then(|s| s.to_str())
            .map(sanitize_lease_name)
            .unwrap_or_else(|| "wt".into());
        let name = unique_lease_name(&existing_leases, &base_name);
        let base_sha = if !target_sha.is_empty() && !head.is_empty() {
            repo.merge_base(&target_sha, &head)
                .unwrap_or_else(|| target_sha.clone())
        } else {
            head.clone()
        };
        repo.update_local_ref(&base_ref_name(&name), &base_sha)?;

        let now = now_unix();
        let lease = WorktreeLease {
            name: name.clone(),
            path: canon.display().to_string(),
            branch: wt.branch.clone().unwrap_or_else(|| "HEAD".into()),
            state: LeaseState::Claimable,
            landed: false,
            archived: false,
            from: Vec::new(),
            deps: Vec::new(),
            locks: Vec::new(),
            owner: None,
            session: None,
            origin_session: None,
            pid: None,
            created_at: now,
            updated_at: now,
            expires_at: now,
            submitted_item_id: None,
            submitted_sha: None,
            failure_id: Some(wt_card_id(&name)),
            archive_ref: None,
            slot: None,
            alias_path: None,
            meta: Default::default(),
        };

        {
            let _lock = StateLock::acquire_blocking(paths)?;
            save_lease_unlocked(paths, &lease)?;
        }
        let card_path = write_abandoned_card(
            repo,
            paths,
            &lease,
            &existing_leases,
            &base_sha,
            None,
            "unmanaged worktree with uncommitted or unlanded work discovered by scan",
        )?;
        fire_on_abandon(&cfg, &main_root, &lease, None, &card_path);
        existing_leases.push(lease);
        adopted_claimable.push(name);
    }

    Ok(AdoptScanReport {
        pruned,
        reaped,
        adopted_claimable,
        skipped,
    })
}


pub fn sweep_expired_leases(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    target_sha: &str,
) -> Result<()> {
    if !paths.leases_dir.exists() {
        return Ok(());
    }
    let all_leases = load_all_leases_unlocked(paths);
    if all_leases.is_empty() {
        return Ok(());
    }
    let now = now_unix();
    let main_root = repo.main_root();

    for lease in &all_leases {
        if lease.state != LeaseState::Active {
            continue;
        }
        let ttl_expired = now > lease.expires_at;
        let pid_dead = lease.pid.is_some_and(|pid| !is_pid_alive(pid));
        if !ttl_expired && !pid_dead {
            continue;
        }

        let wt_path = Path::new(&lease.path);
        if is_protected_worktree(wt_path, &main_root, &cfg.worktrees.protect) {
            continue;
        }

        let has_live_dep = !live_dependents(&all_leases, &lease.name).is_empty();
        let is_empty = if wt_path.exists() {
            let clean = GitRepo::is_worktree_clean_at(wt_path).unwrap_or(false);
            let unlanded = lease_has_own_unlanded_commits(repo, wt_path, &lease.name, target_sha);
            clean && !unlanded
        } else {
            true
        };

        if is_empty && !has_live_dep {
            let parked =
                reap_or_park_worktree_and_refs(repo, paths, cfg, &main_root, lease, target_sha);
            {
                let _lock = StateLock::acquire_blocking(paths)?;
                if let Some(mut cur) = read_lease_unlocked(paths, &lease.name) {
                    if cur.state == LeaseState::Active {
                        cur.state = LeaseState::Reaped;
                        cur.owner = None;
                        cur.pid = None;
                        cur.locks.clear();
                        cur.updated_at = now;
                        save_lease_unlocked(paths, &cur)?;
                    }
                }
            }
            if !parked {
                fire_on_prune(cfg, &main_root, &lease.path, &lease.name, "expired_empty");
            }
            let _ = append_event(
                paths,
                &EventRecord {
                    ts: now,
                    kind: "lease_expired".into(),
                    item_id: Some(lease.name.clone()),
                    slug: Some(lease.name.clone()),
                    task_id: None,
                    state: Some(LeaseState::Reaped.as_str().into()),
                    batch_number: None,
                    sha: None,
                    duration_secs: None,
                    detail: Some("empty expired lease auto-reaped".into()),
                },
            );
        } else {
            let prev_owner = lease.owner.clone();
            let updated = {
                let _lock = StateLock::acquire_blocking(paths)?;
                if let Some(mut cur) = read_lease_unlocked(paths, &lease.name) {
                    if cur.state != LeaseState::Active {
                        continue;
                    }
                    cur.state = LeaseState::Claimable;
                    cur.owner = None;
                    cur.pid = None;
                    cur.failure_id = Some(wt_card_id(&cur.name));
                    cur.updated_at = now;
                    save_lease_unlocked(paths, &cur)?;
                    cur
                } else {
                    continue;
                }
            };
            // Remove any stale claim ref so the newly Claimable card is immediately claimable.
            let card_id = wt_card_id(&updated.name);
            repo.delete_local_ref(&format!(
                "{}{}",
                cfg.queue.normalized_claimed_prefix(),
                card_id
            ));
            let base_sha = repo
                .rev_parse_opt(&base_ref_name(&updated.name))
                .unwrap_or_else(|| target_sha.to_string());
            let reason_summary = if pid_dead {
                format!("lease '{}' owner pid exited with unlanded/dirty work", updated.name)
            } else {
                format!("lease '{}' TTL expired with unlanded/dirty work", updated.name)
            };
            let card_path = write_abandoned_card(
                repo,
                paths,
                &updated,
                &all_leases,
                &base_sha,
                prev_owner.as_deref(),
                &reason_summary,
            )?;
            fire_on_abandon(cfg, &main_root, &updated, prev_owner.as_deref(), &card_path);
            let _ = append_event(
                paths,
                &EventRecord {
                    ts: now,
                    kind: "lease_expired".into(),
                    item_id: Some(updated.name.clone()),
                    slug: Some(updated.name.clone()),
                    task_id: None,
                    state: Some(LeaseState::Claimable.as_str().into()),
                    batch_number: None,
                    sha: Some(base_sha),
                    duration_secs: None,
                    detail: Some(reason_summary),
                },
            );
        }
    }
    Ok(())
}

/// Called by `drain` after a queued item settles (`landed = true` or `landed = false` / Quarantined).
/// MUST be called OUTSIDE `StateLock` because it removes worktrees and acquires `StateLock` internally.
pub fn on_item_settled(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    item: &QueueItem,
    landed: bool,
    failure_id: Option<&str>,
    target_sha: &str,
) -> Result<()> {
    let Some(ref lease_name) = item.lease_id else {
        return Ok(());
    };
    let Some(lease) = read_lease_unlocked(paths, lease_name) else {
        return Ok(());
    };
    let main_root = repo.main_root();
    let now = now_unix();

    if landed {
        let wt_path = Path::new(&lease.path);
        let safe_to_reap = if !wt_path.exists() {
            true
        } else if is_protected_worktree(wt_path, &main_root, &cfg.worktrees.protect) {
            false
        } else {
            let clean = GitRepo::is_worktree_clean_at(wt_path).unwrap_or(false);
            let wt_head = GitRepo::run_git(wt_path, &["rev-parse", "--verify", "HEAD"])
                .ok()
                .map(|s| s.trim().to_string());
            let head_matches = wt_head.as_deref() == lease.submitted_sha.as_deref()
                || wt_head.as_deref() == Some(item.sha.as_str())
                || !GitRepo::has_unlanded_commits_at(wt_path, target_sha);
            clean && head_matches
        };

        if safe_to_reap {
            let parked =
                reap_or_park_worktree_and_refs(repo, paths, cfg, &main_root, &lease, target_sha);
            crate::engine::metrics::record(
                &crate::engine::metrics::repo_metrics_path(&paths.root),
                &crate::engine::metrics::MetricsEvent::Worktree {
                    ts: crate::engine::metrics::now_unix(),
                    repo: repo.repo_name(),
                    action: "prune".into(),
                },
            );
            {
                let _lock = StateLock::acquire_blocking(paths)?;
                if let Some(mut cur) = read_lease_unlocked(paths, lease_name) {
                    cur.landed = true;
                    cur.state = LeaseState::Reaped;
                    cur.owner = None;
                    cur.pid = None;
                    cur.locks.clear();
                    cur.updated_at = now;
                    save_lease_unlocked(paths, &cur)?;
                }
            }
            if !parked {
                fire_on_prune(cfg, &main_root, &lease.path, lease_name, "landed");
            }
        } else {
            // Safety belt: mark landed=true (monotonic), NEVER delete stray dirty/unsubmitted files!
            let all_leases = load_all_leases_unlocked(paths);
            let updated = {
                let _lock = StateLock::acquire_blocking(paths)?;
                if let Some(mut cur) = read_lease_unlocked(paths, lease_name) {
                    cur.landed = true;
                    cur.state = LeaseState::Claimable;
                    cur.owner = None;
                    cur.pid = None;
                    cur.locks.clear();
                    cur.failure_id = Some(wt_card_id(&cur.name));
                    cur.updated_at = now;
                    save_lease_unlocked(paths, &cur)?;
                    cur
                } else {
                    return Ok(());
                }
            };
            let _ = write_abandoned_card(
                repo,
                paths,
                &updated,
                &all_leases,
                target_sha,
                lease.owner.as_deref(),
                "submitted commit landed, but stray uncommitted/unsubmitted changes remain in worktree",
            );
        }
    } else {
        // Quarantined -> the SUBMITTER keeps the worktree to fix it (StackOwnership.tla): lease
        // returns to Active, owned by the item's owner for the owner window. If that lapses, the
        // expired-lease sweep turns it Claimable (salvage = a new submission, never a revival).
        let _lock = StateLock::acquire_blocking(paths)?;
        if let Some(mut cur) = read_lease_unlocked(paths, lease_name) {
            cur.state = LeaseState::Active;
            cur.owner = item
                .owner
                .clone()
                .or_else(|| item.submitted_by.clone())
                .or_else(|| cur.owner.clone());
            cur.pid = None;
            cur.failure_id = failure_id.map(str::to_string).or_else(|| Some(item.id.clone()));
            cur.expires_at = cur.expires_at.max(now.saturating_add(cfg.queue.owner_ttl_secs.max(1)));
            cur.updated_at = now;
            save_lease_unlocked(paths, &cur)?;
        }
    }
    Ok(())
}

/// Called after an item is cancelled/reaped (outside `StateLock`): hand its worktree back to the
/// item's submitter as an Active lease so they can resubmit fresh (their answer was
/// `cancelled`/`parent_cancelled`). If nobody returns, the normal expired-lease sweep applies.
pub fn on_item_cancelled(paths: &MqPaths, cfg: &MqConfig, item: &QueueItem) -> Result<()> {
    let Some(ref lease_name) = item.lease_id else {
        return Ok(());
    };
    let _lock = StateLock::acquire_blocking(paths)?;
    let Some(mut cur) = read_lease_unlocked(paths, lease_name) else {
        return Ok(());
    };
    let ours = cur.submitted_item_id.as_deref() == Some(item.id.as_str())
        || cur.failure_id.as_deref() == Some(item.id.as_str());
    if !ours || !matches!(cur.state, LeaseState::Submitted | LeaseState::Active) {
        return Ok(());
    }
    let now = now_unix();
    cur.state = LeaseState::Active;
    cur.owner = item
        .owner
        .clone()
        .or_else(|| item.submitted_by.clone())
        .or_else(|| cur.owner.clone());
    cur.pid = None;
    cur.failure_id = None;
    cur.submitted_item_id = None;
    cur.submitted_sha = None;
    cur.expires_at = now.saturating_add(cfg.worktrees.default_ttl_secs.max(1));
    cur.updated_at = now;
    save_lease_unlocked(paths, &cur)?;
    Ok(())
}

/// Transition a `Claimable` lease to `Active` when `git mq claim` wins the CAS lock.
/// Preserves `origin_session`, sets fresh TTL, new `owner`, and new `session`.
pub fn on_lease_claimed(
    paths: &MqPaths,
    lease_name: &str,
    owner: &str,
    session: Option<&str>,
    ttl_secs: u64,
    remove_abandoned_card: bool,
) -> Result<Option<WorktreeLease>> {
    let _lock = StateLock::acquire_blocking(paths)?;
    let Some(mut lease) = read_lease_unlocked(paths, lease_name) else {
        return Ok(None);
    };
    let now = now_unix();
    let ttl = ttl_secs.max(1);
    lease.state = LeaseState::Active;
    lease.owner = Some(owner.to_string());
    if lease.origin_session.is_none() {
        lease.origin_session = lease.session.clone();
    }
    if let Some(s) = session {
        lease.session = Some(s.to_string());
    }
    lease.expires_at = now.saturating_add(ttl);
    lease.updated_at = now;
    lease.submitted_item_id = None;
    lease.submitted_sha = None;
    save_lease_unlocked(paths, &lease)?;

    if remove_abandoned_card {
        let _ = fs::remove_file(paths.failure_path(&wt_card_id(lease_name)));
    }
    Ok(Some(lease))
}


fn has_active_quarantine_for_lease(paths: &MqPaths, lease_name: &str) -> bool {
    let Ok(entries) = fs::read_dir(&paths.failures_dir) else {
        return false;
    };
    for ent in entries.flatten() {
        let path = ent.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(rep) = serde_json::from_str::<FailureReport>(&raw) else {
            continue;
        };
        if rep.kind != CARD_KIND_ABANDONED_WORKTREE
            && (rep.slug == lease_name || rep.lease_id.as_deref() == Some(lease_name))
        {
            return true;
        }
    }
    false
}

fn write_abandoned_card(
    repo: &GitRepo,
    paths: &MqPaths,
    lease: &WorktreeLease,
    all_leases: &[WorktreeLease],
    base_sha: &str,
    prev_owner: Option<&str>,
    summary: &str,
) -> Result<PathBuf> {
    let card_id = wt_card_id(&lease.name);
    if has_active_quarantine_for_lease(paths, &lease.name) {
        return Ok(paths.failure_path(&card_id));
    }
    let wt_path = Path::new(&lease.path);
    let head_sha = if wt_path.exists() {
        GitRepo::run_git(wt_path, &["rev-parse", "--verify", "HEAD"])
            .map(|s| s.trim().to_string())
            .unwrap_or_default()
    } else {
        repo.rev_parse_opt(&lease.branch).unwrap_or_default()
    };

    let commits: Vec<String> = if wt_path.exists() && !base_sha.is_empty() && !head_sha.is_empty() {
        let range = format!("{base_sha}..{head_sha}");
        GitRepo::run_git(wt_path, &["log", "--oneline", "-n", "10", &range])
            .map(|s| s.lines().map(ToOwned::to_owned).collect())
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    let diff_stat = if wt_path.exists() {
        let dirty_stat = GitRepo::run_git(wt_path, &["status", "--short"])
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let commit_stat = if !base_sha.is_empty() && !head_sha.is_empty() && base_sha != head_sha {
            let range = format!("{base_sha}..{head_sha}");
            GitRepo::run_git(wt_path, &["diff", "--stat", &range])
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        } else {
            None
        };
        match (commit_stat, dirty_stat) {
            (Some(c), Some(d)) => Some(format!("{c}\n[uncommitted]\n{d}")),
            (Some(c), None) => Some(c),
            (None, Some(d)) => Some(d),
            (None, None) => None,
        }
    } else {
        None
    };

    let card_id = wt_card_id(&lease.name);
    let dependents = live_dependents(all_leases, &lease.name);
    let origin = lease.origin_session.clone().or_else(|| lease.session.clone());
    let report = FailureReport {
        schema_version: 1,
        kind: CARD_KIND_ABANDONED_WORKTREE.into(),
        item_id: card_id.clone(),
        slug: lease.name.clone(),
        sha: head_sha,
        base_sha: base_sha.to_string(),
        reason: QuarantineReason::Abandoned,
        gate: "worktree".into(),
        exit_code: None,
        summary: summary.to_string(),
        tail: String::new(),
        retry_command: format!("cd {} && git mq sync && git mq submit", lease.path),
        next_action: format!(
            "Run `git mq claim {} --owner <agent>`, resume in {}, and run `git mq submit` (or `git mq wt rm {} --archive`).",
            card_id, lease.path, lease.name
        ),
        log_path: String::new(),
        failed_ref: String::new(),
        submitted_by: prev_owner.map(str::to_string).or_else(|| lease.owner.clone()),
        session: lease.session.clone().or_else(|| origin.clone()),
        origin_session: origin,
        worktree_path: Some(lease.path.clone()),
        branch: Some(lease.branch.clone()),
        lease_id: Some(lease.name.clone()),
        deps: lease.deps.clone(),
        dependents,
        commits,
        diff_stat,
        timestamp: now_unix(),
        owner: None,
        owner_expires_at: None,
        blocked: Vec::new(),
    };

    let json = report.to_bounded_json();
    let card_path = paths.failure_path(&card_id);
    write_atomic(&card_path, json.as_bytes())?;
    Ok(card_path)
}

pub(super) fn fire_on_prune(cfg: &MqConfig, main_root: &Path, wt_path: &str, lease_id: &str, outcome: &str) {
    if cfg.hooks.on_prune.trim().is_empty() {
        return;
    }
    let _ = run_hook_envs(
        &cfg.hooks.on_prune,
        main_root,
        &[
            ("MQ_WORKTREE_PATH", wt_path),
            ("MQ_LEASE_ID", lease_id),
            ("MQ_OUTCOME", outcome),
        ],
    );
}

fn fire_on_abandon(
    cfg: &MqConfig,
    main_root: &Path,
    lease: &WorktreeLease,
    prev_owner: Option<&str>,
    card_path: &Path,
) {
    if cfg.hooks.on_abandon.trim().is_empty() {
        return;
    }
    let session = lease
        .session
        .as_deref()
        .or(lease.origin_session.as_deref())
        .unwrap_or("");
    let owner = prev_owner.or(lease.owner.as_deref()).unwrap_or("");
    let card_str = card_path.display().to_string();
    let _ = run_hook_envs(
        &cfg.hooks.on_abandon,
        main_root,
        &[
            ("MQ_SESSION", session),
            ("MQ_OWNER", owner),
            ("MQ_LEASE_ID", &lease.name),
            ("MQ_WORKTREE_PATH", &lease.path),
            ("MQ_CARD_PATH", &card_str),
        ],
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::wt::lease::validate_lease_name;

    #[test]
    fn validates_lease_names() {
        assert!(validate_lease_name("feat-a").is_ok());
        assert!(validate_lease_name("a_1.2").is_ok());
        assert!(validate_lease_name("").is_err());
        assert!(validate_lease_name("-bad").is_err());
        assert!(validate_lease_name(".hidden").is_err());
        assert!(validate_lease_name("a..b").is_err());
        assert!(validate_lease_name("a/b").is_err());
        assert!(validate_lease_name("foo.lock").is_err());
    }

    #[test]
    fn wt_card_id_avoids_double_prefix_and_matches_both() {
        assert_eq!(wt_card_id("feat-a"), "wt-feat-a");
        assert_eq!(wt_card_id("wt-feat-a"), "wt-feat-a");
        assert_eq!(wt_card_id("wt-publish"), "wt-publish");

        assert!(matches_card_or_lease("wt-feat-a", Some("feat-a"), "feat-a"));
        assert!(matches_card_or_lease("wt-feat-a", Some("feat-a"), "wt-feat-a"));
        assert!(matches_card_or_lease("wt-publish", Some("wt-publish"), "wt-publish"));
        assert!(matches_card_or_lease("wt-publish", Some("wt-publish"), "publish"));
        assert!(!matches_card_or_lease("wt-feat-a", Some("feat-a"), "feat-b"));
        assert!(matches_card_or_lease("item-1234", None, "item-1234"));
        assert!(!matches_card_or_lease("item-1234", None, "wt-item-1234"));
    }

    #[test]
    fn cycle_detection_rejects_self_and_transitive_cycles() {
        let mk = |name: &str, deps: &[&str]| WorktreeLease {
            name: name.into(),
            path: format!("/tmp/{name}"),
            branch: format!("wt/{name}"),
            state: LeaseState::Active,
            landed: false,
            archived: false,
            from: Vec::new(),
            deps: deps.iter().map(|s| (*s).to_string()).collect(),
            locks: Vec::new(),
            owner: Some("ag".into()),
            session: None,
            origin_session: None,
            pid: None,
            created_at: 0,
            updated_at: 0,
            expires_at: 100,
            submitted_item_id: None,
            submitted_sha: None,
            failure_id: None,
            archive_ref: None,
            slot: None,
            alias_path: None,
            meta: Default::default(),
        };
        let leases = vec![mk("a", &[]), mk("b", &["a"])];
        assert!(would_introduce_cycle(&leases, "c", &["c".into()]));
        assert!(!would_introduce_cycle(&leases, "c", &["a".into(), "b".into()]));
        let cyclic = vec![mk("a", &["b"]), mk("b", &["c"])];
        assert!(would_introduce_cycle(&cyclic, "c", &["a".into()]));
    }

    #[test]
    fn format_dag_human_shows_slot_and_alias_path() {
        let rep = DagReport {
            nodes: vec![DagNode {
                name: "feat-auth".into(),
                state: LeaseState::Active,
                landed: false,
                archived: false,
                path: "/repo/local/wt-slot-1".into(),
                branch: "wt/feat-auth".into(),
                from: vec![],
                deps: vec![],
                dependents: vec![],
                locks: vec![],
                owner: Some("dev".into()),
                session: None,
                origin_session: None,
                expires_at: 0,
                expired: false,
                submitted_item_id: None,
                queue_state: None,
                failure_id: None,
                slot: Some("wt-slot-1".into()),
                alias_path: Some("/repo/local/feat-auth".into()),
                meta: Default::default(),
            }],
            edges: vec![],
            claimable: vec![],
            ready: vec!["feat-auth".into()],
        };
        let rendered = format_dag_human(&rep);
        assert!(rendered.contains("slot=wt-slot-1"), "rendered={rendered}");
        assert!(
            rendered.contains("(/repo/local/feat-auth)"),
            "rendered={rendered}"
        );
    }
}
