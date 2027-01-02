use anyhow::{anyhow, bail, Result};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use crate::core::failure::{FailureReport, CARD_KIND_ABANDONED_WORKTREE};
use crate::core::state::{EventRecord, ItemState, QuarantineReason, QueueItem};
use crate::engine::config::{load_trusted_target_config, MqConfig};
use crate::engine::git::{GitRepo, LinkedWorktreeInfo};
use crate::engine::lock::{MqPaths, StateLock};
use crate::engine::metrics::now_unix;
use crate::engine::store::append_event;
use crate::engine::sync::{latest_target_sha, run_hook_envs};
use crate::engine::wt::lease::{
    base_ref_name, canonicalize_best_effort, find_lease_by_worktree, live_dependents,
    read_lease_unlocked, sanitize_lease_name, save_lease_unlocked, strict_leases, wt_card_id,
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

fn can_adopt(path: &Path, main_root: &Path, cfg: &MqConfig) -> bool {
    cfg.worktrees.pool_size == 0
        || cfg.worktrees.allow_overflow
        || is_pool_slot_path(path, main_root, cfg)
}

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

    let _lock = StateLock::acquire_blocking(paths)?;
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

    if !can_adopt(&target_canon, &main_root, &cfg) {
        bail!("adopting a worktree outside the pool requires allow_overflow = true");
    }
    let existing_leases = strict_leases(paths)?;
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
        generation: super::lease::next_generation(
            &existing_leases,
            crate::engine::ledger_io::reaped_generation_floor(paths),
            &name,
        )?,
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
        pid_start: None,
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
    let scan_lock = StateLock::acquire_blocking(paths)?;
    let pre_worktrees: Vec<LinkedWorktreeInfo> = repo.list_worktrees()?;
    let _ = GitRepo::run_git(&main_root, &["worktree", "prune", "--expire", "now"]);
    let worktrees: Vec<LinkedWorktreeInfo> = repo.list_worktrees()?;
    drop(scan_lock);
    let live_wt_paths: HashSet<PathBuf> = worktrees.iter().map(|w| w.path.clone()).collect();
    for wt in &pre_worktrees {
        if !is_internal_or_root_worktree(&wt.path, &main_root, paths, &cfg)
            && !live_wt_paths.contains(&wt.path)
        {
            pruned.push(wt.path.display().to_string());
        }
    }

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
        let lock = StateLock::acquire_blocking(paths)?;
        let existing_leases = strict_leases(paths)?;
        if existing_leases
            .iter()
            .any(|l| l.state != LeaseState::Reaped && Path::new(&l.path) == canon)
        {
            skipped.push(wt_display);
            continue;
        }
        let state = crate::engine::store::strict_state(
            paths,
            repo,
            &target_branch,
            "",
            cfg.queue.batch_size,
        )?;
        let head = GitRepo::run_git(&canon, &["rev-parse", "--verify", "HEAD"])
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|_| wt.head.clone());
        // Protect active unmanaged workers: skip any worktree whose HEAD is currently Queued or
        // Testing in state.json, or whose git index/HEAD was modified within the last 5 minutes.
        if (!head.is_empty()
            && state.items.iter().any(|i| {
                matches!(i.state, ItemState::Queued | ItemState::Testing) && i.sha == head
            }))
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
            drop(lock);
            fire_on_prune(
                &cfg,
                &main_root,
                &canon.display().to_string(),
                &base_name,
                "landed_clean",
            );
            reaped.push(canon.display().to_string());
            continue;
        }

        // A claimable lease can become active without another pool allocation.
        if !can_adopt(&canon, &main_root, &cfg) {
            skipped.push(wt_display);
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
            pid_start: None,
            generation: super::lease::next_generation(
            &existing_leases,
            crate::engine::ledger_io::reaped_generation_floor(paths),
            &name,
        )?,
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

        save_lease_unlocked(paths, &lease)?;
        let card_path = write_abandoned_card(
            repo,
            paths,
            &lease,
            &existing_leases,
            &base_sha,
            None,
            "unmanaged worktree with uncommitted or unlanded work discovered by scan",
        )?;
        drop(lock);
        fire_on_abandon(&cfg, &main_root, &lease, None, &card_path);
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
    let candidates = {
        let _lock = StateLock::acquire_blocking(paths)?;
        strict_leases(paths)?
    };
    let main_root = repo.main_root();
    for candidate in candidates {
        if candidate.state != LeaseState::Active
            || (now_unix() <= candidate.expires_at && !candidate.worker_dead())
        {
            continue;
        }
        // Fence stale scans, including same-name reuse and owner transfers.
        // Keep the lock through physical removal; release it before user hooks.
        let lock = StateLock::acquire_blocking(paths)?;
        let all_leases = strict_leases(paths)?;
        let Some(lease) = all_leases.iter().find(|l| **l == candidate) else {
            continue;
        };
        let now = now_unix();
        let pid_dead = lease.worker_dead();
        if now <= lease.expires_at && !pid_dead {
            continue;
        }
        let mut state =
            crate::engine::store::strict_state(paths, repo, "", "", cfg.queue.batch_size)?;
        if state.items.iter().any(|i| {
            i.lease_id.as_ref() == Some(&lease.name)
                && (matches!(i.state, ItemState::Testing | ItemState::Queued)
                    || (i.state.is_active_failure()
                        && (i.owner_alive(now) || i.dispatch_until.is_some_and(|t| t > now))))
        }) {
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
            // Persist the receipt before removing the only evidence of enrollment.
            if lease.meta.group.is_some() || lease.origin_session.is_some() {
                let receipt = crate::core::state::FailureReceipt {
                    id: None,
                    lease_id: Some(lease.name.clone()),
                    group: lease.meta.group.clone(),
                    origin_session: lease.origin_session.clone(),
                    generation: Some(lease.generation),
                };
                if !state.failure_receipts.contains(&receipt) {
                    state.failure_receipts.push(receipt);
                    crate::engine::store::save_state(paths, &state)?;
                }
            }
            let parked =
                reap_or_park_worktree_and_refs(repo, paths, cfg, &main_root, lease, target_sha);
            let mut cur = lease.clone();
            cur.state = LeaseState::Reaped;
            cur.owner = None;
            cur.pid = None;
            cur.pid_start = None;
            cur.locks.clear();
            cur.updated_at = now;
            save_lease_unlocked(paths, &cur)?;
            drop(lock);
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
            let mut updated = lease.clone();
            updated.state = LeaseState::Claimable;
            updated.owner = None;
            updated.pid = None;
            updated.pid_start = None;
            updated.failure_id = Some(wt_card_id(&updated.name));
            updated.updated_at = now;
            save_lease_unlocked(paths, &updated)?;
            // Remove any stale claim so the newly Claimable card is immediately claimable.
            let card_id = wt_card_id(&updated.name);
            let _ = crate::engine::ledger_io::remove_local_claim_locked(paths, &card_id);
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
            drop(lock);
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
    let lock = StateLock::acquire_blocking(paths)?;
    let leases = strict_leases(paths)?;
    let main_root = repo.main_root();
    let now = now_unix();
    let mut pruned = Vec::new();
    for lease in &leases {
        if !owns_submission(lease, item) {
            continue;
        }
        let mut cur = lease.clone();
        cur.updated_at = now;
        cur.pid = None;
        cur.pid_start = None;
        if !landed {
            // Keep the submitter's worktree available for a fix during the owner window.
            cur.state = LeaseState::Active;
            cur.owner = item
                .owner
                .clone()
                .or_else(|| item.submitted_by.clone())
                .or(cur.owner);
            cur.failure_id = Some(failure_id.unwrap_or(&item.id).to_string());
            cur.expires_at = cur
                .expires_at
                .max(now.saturating_add(cfg.queue.owner_ttl_secs.max(1)));
            save_lease_unlocked(paths, &cur)?;
            continue;
        }

        cur.landed = true;
        cur.owner = None;
        cur.locks.clear();
        let wt_path = Path::new(&lease.path);
        let safe_to_reap = if !wt_path.try_exists()? {
            true
        } else if is_protected_worktree(wt_path, &main_root, &cfg.worktrees.protect) {
            false
        } else {
            let clean = GitRepo::is_worktree_clean_at(wt_path).unwrap_or(false);
            let head = GitRepo::run_git(wt_path, &["rev-parse", "--verify", "HEAD"])?;
            clean
                && (Some(head.trim()) == lease.submitted_sha.as_deref()
                    || head.trim() == item.sha
                    || !GitRepo::has_unlanded_commits_at(wt_path, target_sha))
        };
        if safe_to_reap {
            let parked =
                reap_or_park_worktree_and_refs(repo, paths, cfg, &main_root, lease, target_sha);
            cur.state = LeaseState::Reaped;
            save_lease_unlocked(paths, &cur)?;
            pruned.push((lease, parked));
        } else {
            cur.state = LeaseState::Claimable;
            cur.failure_id = Some(wt_card_id(&cur.name));
            save_lease_unlocked(paths, &cur)?;
            write_abandoned_card(
                repo, paths, &cur, &leases, target_sha, lease.owner.as_deref(),
                "submitted commit landed, but stray uncommitted/unsubmitted changes remain in worktree",
            )?;
        }
    }
    drop(lock);
    for (lease, parked) in pruned {
        crate::engine::metrics::record(
            &crate::engine::metrics::repo_metrics_path(&paths.root),
            &crate::engine::metrics::MetricsEvent::Worktree {
                ts: now,
                repo: repo.repo_name(),
                action: "prune".into(),
            },
        );
        if !parked {
            fire_on_prune(cfg, &main_root, &lease.path, &lease.name, "landed");
        }
    }
    Ok(())
}

fn owns_submission(lease: &WorktreeLease, item: &QueueItem) -> bool {
    matches!(lease.state, LeaseState::Submitted | LeaseState::Active)
        && (lease.submitted_item_id.as_ref() == Some(&item.id)
            || lease.failure_id.as_ref() == Some(&item.id))
        && (item.lease_id.as_ref() != Some(&lease.name)
            || item.lease_generation.is_none_or(|g| g == lease.generation))
}

/// Called after an item is cancelled/reaped (outside `StateLock`): hand its worktree back to the
/// item's submitter as an Active lease so they can resubmit fresh (their answer was
/// `cancelled`/`parent_cancelled`). If nobody returns, the normal expired-lease sweep applies.
pub fn on_item_cancelled(paths: &MqPaths, cfg: &MqConfig, item: &QueueItem) -> Result<()> {
    let _lock = StateLock::acquire_blocking(paths)?;
    for mut cur in strict_leases(paths)?
        .into_iter()
        .filter(|l| owns_submission(l, item))
    {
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
    }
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
    expected_id: &str,
) -> Result<Option<WorktreeLease>> {
    let _lock = StateLock::acquire_blocking(paths)?;
    let Some(mut lease) = read_lease_unlocked(paths, lease_name) else {
        return Ok(None);
    };
    let now = now_unix();
    let ttl = ttl_secs.max(1);
    if lease.failure_id.as_deref() != Some(expected_id) {
        return Ok(None);
    }
    if remove_abandoned_card {
        if lease.state != LeaseState::Claimable {
            return Ok(None);
        }
        lease.generation = lease
            .generation
            .checked_add(1)
            .ok_or_else(|| anyhow!("lease generation overflow"))?;
        lease.failure_id = None;
        lease.submitted_item_id = None;
        lease.submitted_sha = None;
    } else if lease.state != LeaseState::Active || lease.failure_id.is_none() {
        return Ok(None);
    }
    lease.state = LeaseState::Active;
    lease.owner = Some(owner.to_string());
    if let Some(s) = session {
        lease.session = Some(s.to_string());
    }
    lease.expires_at = now.saturating_add(ttl);
    lease.updated_at = now;
    save_lease_unlocked(paths, &lease)?;

    if remove_abandoned_card {
        let _ = crate::engine::ledger_io::remove_failure_card_locked(paths, &wt_card_id(lease_name));
    }
    Ok(Some(lease))
}


fn has_active_quarantine_for_lease(paths: &MqPaths, lease_name: &str) -> bool {
    let Ok(list) = crate::engine::ledger_io::load_all_failures(paths) else {
        return false;
    };
    list.iter().any(|rep| {
        rep.kind != CARD_KIND_ABANDONED_WORKTREE
            && (rep.slug == lease_name || rep.lease_id.as_deref() == Some(lease_name))
    })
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
        conflicted_files: Vec::new(),
    };

    let json = report.to_bounded_json();
    crate::engine::ledger_io::save_failure_card_locked(paths, &card_id, &json)?;
    let card_path = paths.failure_path(&card_id);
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
            pid_start: None,
            generation: 1,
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
