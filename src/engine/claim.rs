use anyhow::{anyhow, bail, Result};

use crate::core::failure::{FailureReport, CARD_KIND_ABANDONED_WORKTREE, CARD_KIND_QUARANTINED};
use crate::core::scheduler::{select_batch_with_leases, unlanded_descendants};
use crate::core::state::{EventRecord, ItemState, QuarantineReason, QueueItem, QueueState};
use crate::engine::config::{load_trusted_config, MqConfig};
use crate::engine::drain::{effective_queue_remote, effective_remote};
use crate::engine::git::GitRepo;
use crate::engine::lock::MqPaths;
use crate::engine::metrics::now_unix;
use crate::engine::queue::cancel_in_state;
use crate::engine::store::{append_event, load_failures, load_state, update_state};
use crate::engine::wt;

/// Active or expired lease stored as a commit under `refs/mq/claimed/<id>`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ClaimLease {
    pub item_id: String,
    pub owner: String,
    pub claimed_at: u64,
    pub expires_at: u64,
    #[serde(default)]
    pub lease_sha: String,
}

/// Structured outcome of `git mq claim`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ClaimReport {
    pub status: String,
    pub lease: Option<ClaimLease>,
    pub failure: Option<FailureReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    pub next_action: String,
}

/// Read the current lease on `item_id`, if any.
/// Local mode reads directly from `ledger.log` (0 `git` forks); remote mode syncs `refs/mq/claimed/*`.
pub fn read_claim(
    repo: &GitRepo,
    cfg: &MqConfig,
    remote: Option<&str>,
    item_id: &str,
) -> Option<ClaimLease> {
    if let Some(rem) = remote {
        let ref_name = format!("{}{item_id}", cfg.queue.normalized_claimed_prefix());
        repo.fetch_ref_prefix(rem, &cfg.queue.normalized_claimed_prefix());
        let (sha, body) = repo.read_lease_ref(&ref_name)?;
        let mut lease: ClaimLease = serde_json::from_str(&body).ok()?;
        lease.lease_sha = sha;
        return Some(lease);
    }
    let paths = MqPaths::from_common_dir(repo.common_dir());
    crate::engine::ledger_io::read_local_claim(&paths, item_id)
}

/// True when `item_id` currently has an unexpired active claim.
pub fn has_active_claim(
    repo: &GitRepo,
    cfg: &MqConfig,
    remote: Option<&str>,
    item_id: &str,
    now: u64,
) -> bool {
    read_claim(repo, cfg, remote, item_id)
        .map(|l| l.item_id == item_id && l.expires_at > now && !super::fixer::crashed(repo, &l))
        .unwrap_or(false)
}

/// Atomically claim one quarantined failure or abandoned worktree (specific `id` or oldest unclaimed `--next`).
/// Mirrors `formal/tla/ClaimLease.tla`: CAS create on fresh, CAS steal on expired TTL.
pub fn claim_failure(
    repo: &GitRepo,
    paths: &MqPaths,
    id: Option<&str>,
    owner: &str,
    session: Option<&str>,
    ttl_secs: u64,
    local_only: bool,
) -> Result<ClaimReport> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let remote = effective_queue_remote(repo, &cfg, local_only);
    let claimed_prefix = cfg.queue.normalized_claimed_prefix();
    if let Some(rem) = remote.as_deref() {
        repo.fetch_ref_prefix(rem, &claimed_prefix);
    }

    let failures = load_failures(paths)?;
    let candidates: Vec<FailureReport> = match id {
        Some(target) => failures
            .into_iter()
            .filter(|f| wt::matches_card_or_lease(&f.item_id, f.lease_id.as_deref(), target))
            .collect(),
        None => failures,
    };
    if candidates.is_empty() {
        return Ok(ClaimReport {
            status: "none_available".into(),
            lease: None,
            failure: None,
            worktree_path: None,
            next_action: "No quarantined failures or abandoned worktrees available to claim.".into(),
        });
    }

    let now = now_unix();
    let ttl = ttl_secs.max(1);
    let mut last_owner: Option<ClaimLease> = None;
    let mut expired_item: Option<String> = None;
    let mut owned_item: Option<(String, String)> = None;
    let target_branch = repo
        .detect_target_branch(
            effective_remote(repo, &cfg, local_only).as_deref(),
            &cfg.queue.target_branch,
        )
        .unwrap_or_default();
    let state = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);

    for fail in candidates {
        // Quarantined queue items are OWNED by their submitter (StackOwnership.tla): claims only
        // renew or (by explicit id) transfer a live owner window; an expired one is never revived.
        let queue_item = (fail.kind == CARD_KIND_QUARANTINED)
            .then(|| state.items.iter().find(|i| i.id == fail.item_id))
            .flatten();
        if fail.kind == CARD_KIND_QUARANTINED && queue_item.is_none() {
            continue;
        }
        if let Some(it) = queue_item {
            if !it.state.is_active_failure() {
                continue;
            }
            if it.owner_expires_at.is_some() && !it.owner_alive(now) {
                expired_item = Some(it.id.clone());
                continue;
            }
            if id.is_none() {
                if let Some(o) = it.owner.as_deref().filter(|o| *o != owner) {
                    owned_item = Some((it.id.clone(), o.to_string()));
                    continue;
                }
            }
        }

        let ref_name = format!("{claimed_prefix}{}", fail.item_id);
        let won_lease: Option<ClaimLease> = if let Some(rem) = remote.as_deref() {
            let existing = repo.read_lease_ref(&ref_name).and_then(|(sha, body)| {
                serde_json::from_str::<ClaimLease>(&body).ok().map(|mut l| {
                    l.lease_sha = sha;
                    l
                })
            });
            let expected_old = match existing {
                Some(ref cur)
                    if cur.expires_at > now
                        && !super::fixer::crashed(repo, cur)
                        && (cur.owner != owner || owner == "git-mq-fix") =>
                {
                    last_owner = Some(cur.clone());
                    continue;
                }
                Some(ref prior) => Some(prior.lease_sha.as_str()),
                None => None,
            };
            let mut lease = ClaimLease {
                item_id: fail.item_id.clone(),
                owner: owner.to_string(),
                claimed_at: now,
                expires_at: now.saturating_add(ttl),
                lease_sha: String::new(),
            };
            let payload = serde_json::to_string(&lease)?;
            let commit_sha = repo.create_lease_commit(&payload)?;
            if repo.cas_update_ref(Some(rem), &ref_name, &commit_sha, expected_old)? {
                lease.lease_sha = commit_sha;
                Some(lease)
            } else {
                repo.fetch_ref_prefix(rem, &claimed_prefix);
                if let Some((sha, body)) = repo.read_lease_ref(&ref_name) {
                    if let Ok(mut cur) = serde_json::from_str::<ClaimLease>(&body) {
                        cur.lease_sha = sha;
                        last_owner = Some(cur);
                    }
                }
                None
            }
        } else {
            let _lock = crate::engine::lock::StateLock::acquire_blocking(paths)?;
            match crate::engine::ledger_io::cas_local_claim_locked(
                paths,
                &fail.item_id,
                owner,
                now,
                ttl,
                &|cur| super::fixer::crashed(repo, cur),
            )? {
                Ok(lease) => Some(lease),
                Err(cur) => {
                    last_owner = Some(cur);
                    None
                }
            }
        };

        if let Some(lease) = won_lease {
            if queue_item.is_some() {
                if let Err(e) =
                    extend_owner_window(repo, paths, &cfg, &fail.item_id, Some(owner), ttl)
                {
                    if remote.is_some() {
                        let _ = repo.delete_ref(remote.as_deref(), &ref_name);
                    } else if let Ok(_lock) = crate::engine::lock::StateLock::acquire_blocking(paths)
                    {
                        let _ = crate::engine::ledger_io::remove_local_claim_locked(
                            paths,
                            &fail.item_id,
                        );
                    }
                    let msg = e.to_string();
                    return Ok(ClaimReport {
                        status: if msg.contains("handed off") {
                            "handoff_limit"
                        } else {
                            "owner_expired"
                        }
                        .into(),
                        lease: None,
                        failure: None,
                        worktree_path: None,
                        next_action: msg,
                    });
                }
            }
            let is_abandoned_wt = fail.kind == CARD_KIND_ABANDONED_WORKTREE;
            if let Some(ref lease_name) = fail.lease_id {
                let _ = wt::on_lease_claimed(
                    paths,
                    lease_name,
                    owner,
                    session,
                    ttl,
                    is_abandoned_wt,
                    &fail.item_id,
                );
            }
            let _ = append_event(
                paths,
                &EventRecord {
                    ts: now,
                    kind: "claimed".into(),
                    item_id: Some(fail.item_id.clone()),
                    slug: fail.lease_id.clone(),
                    task_id: None,
                    state: Some("claimed".into()),
                    batch_number: None,
                    sha: Some(fail.sha.clone()),
                    duration_secs: None,
                    detail: Some(format!("owner={owner} ttl={ttl}s kind={}", fail.kind)),
                },
            );
            let worktree_path = fail.worktree_path.clone();
            let next_action = if is_abandoned_wt {
                let wt_str = worktree_path.as_deref().unwrap_or("<worktree>");
                let br = fail.branch.as_deref().unwrap_or("HEAD");
                format!(
                    "Resume work in {wt_str} (branch {br}) and run `git mq submit` when ready."
                )
            } else if let Some(ref wt_str) = worktree_path {
                format!(
                    "Resume in {wt_str}, fix failing gate '{}', and run `git mq submit`.",
                    fail.gate
                )
            } else {
                format!(
                    "{} Then run `git mq submit --replaces {} --name {}`.",
                    fail.retry_command, fail.item_id, fail.slug
                )
            };
            return Ok(ClaimReport {
                status: "claimed".into(),
                lease: Some(lease),
                failure: Some(fail),
                worktree_path,
                next_action,
            });
        }
    }

    if let Some(cur) = last_owner {
        Ok(ClaimReport {
            status: "already_claimed".into(),
            lease: Some(cur.clone()),
            failure: None,
            worktree_path: None,
            next_action: format!(
                "Item '{}' is actively claimed by '{}' until unix {}. Pick another task.",
                cur.item_id, cur.owner, cur.expires_at
            ),
        })
    } else if let Some(exp) = expired_item {
        Ok(ClaimReport {
            status: "owner_expired".into(),
            lease: None,
            failure: None,
            worktree_path: None,
            next_action: format!(
                "Owner window for '{exp}' expired; ownership is never revived. It is reaped when a blocked waiter or drain sees it. Submit fresh work instead."
            ),
        })
    } else if let Some((oid, o)) = owned_item {
        Ok(ClaimReport {
            status: "owned_by_submitter".into(),
            lease: None,
            failure: None,
            worktree_path: None,
            next_action: format!(
                "'{oid}' is owned by its submitter '{o}' (accountable until its owner window lapses). Claim it explicitly by id only if they hand it to you."
            ),
        })
    } else {
        Ok(ClaimReport {
            status: "none_available".into(),
            lease: None,
            failure: None,
            worktree_path: None,
            next_action: "No unclaimed failures remain.".into(),
        })
    }
}

/// `Reap` in `formal/tla/StackOwnership.tla`: every quarantined item whose owner window lapsed
/// while at least one queued item is blocked on it becomes `Abandoned`, and its unlanded
/// descendants are cancelled (`parent X abandoned`). Ownership is never revived.
pub fn reap_expired_owners_in_state(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    remote: Option<&str>,
    state: &mut QueueState,
    now: u64,
) -> Result<Vec<QueueItem>> {
    let lease_ctx = wt::build_lease_dep_context_for_state(paths, state);
    let roots: Vec<(String, Option<String>)> = state
        .items
        .iter()
        .filter(|i| {
            i.state.is_active_failure()
                && !i.owner_alive(now)
                && i.dispatch_until.is_none_or(|t| t <= now)
        })
        .map(|i| {
            (
                i.id.clone(),
                i.owner.clone().or_else(|| i.submitted_by.clone()),
            )
        })
        .collect();
    let mut out = Vec::new();
    for (root, owner) in roots {
        let descendants = unlanded_descendants(&state.items, &root, &lease_ctx);
        let someone_waits = descendants
            .iter()
            .any(|d| state.items.iter().any(|i| &i.id == d && matches!(i.state, ItemState::Queued)));
        if !someone_waits {
            continue;
        }
        let who = owner.as_deref().unwrap_or("unknown");
        let mut plan = vec![(
            root.clone(),
            QuarantineReason::Abandoned,
            format!("owner window expired (owner {who}); reaped by a blocked waiter"),
        )];
        for d in &descendants {
            plan.push((
                d.clone(),
                QuarantineReason::Cancelled,
                format!("parent {root} abandoned: owner window expired"),
            ));
        }
        out.extend(cancel_in_state(repo, paths, cfg, remote, state, &plan)?);
    }
    Ok(out)
}

fn has_reapable_expired_owner(paths: &MqPaths, state: &QueueState, now: u64) -> bool {
    let mut lease_ctx = None;
    for item in &state.items {
        if !(item.state.is_active_failure()
            && !item.owner_alive(now)
            && item.dispatch_until.is_none_or(|t| t <= now))
        {
            continue;
        }
        let ctx = lease_ctx.get_or_insert_with(|| wt::build_lease_dep_context_for_state(paths, state));
        let descendants = unlanded_descendants(&state.items, &item.id, ctx);
        if descendants
            .iter()
            .any(|d| state.items.iter().any(|i| &i.id == d && matches!(i.state, ItemState::Queued)))
        {
            return true;
        }
    }
    false
}

/// Waiter-side reaper (`submit --wait` / `watch` loops, drain start). Returns reaped/cancelled ids.
pub fn reap_expired_owners(repo: &GitRepo, paths: &MqPaths, local_only: bool) -> Result<Vec<String>> {
    let (cfg, _) = load_trusted_config(repo, None, None, None)?;
    let target_remote = effective_remote(repo, &cfg, local_only);
    let queue_remote = effective_queue_remote(repo, &cfg, local_only);
    let target_branch =
        repo.detect_target_branch(target_remote.as_deref(), &cfg.queue.target_branch)?;
    let now = now_unix();
    // Cheap read-only probe first so idle waiters (including expired failures with no
    // queued dependents) never acquire StateLock or append no-op ledger frames.
    let probe = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
    if !has_reapable_expired_owner(paths, &probe, now) {
        return Ok(Vec::new());
    }
    let cancelled = update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |state| {
        reap_expired_owners_in_state(repo, paths, &cfg, queue_remote.as_deref(), state, now)
    })?;
    for it in &cancelled {
        let _ = wt::on_item_cancelled(paths, &cfg, it);
    }
    Ok(cancelled.into_iter().map(|i| i.id).collect())
}

/// Extend (never revive) a quarantined item's owner window, optionally transferring ownership.
/// Returns the new expiry, or an error if the window already lapsed.
pub fn extend_owner_window(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    item_id: &str,
    new_owner: Option<&str>,
    ttl_secs: u64,
) -> Result<u64> {
    let target_branch = repo.detect_target_branch(None, &cfg.queue.target_branch)?;
    update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |state| {
        let now = now_unix();
        let item = state
            .items
            .iter_mut()
            .find(|i| i.id == item_id)
            .ok_or_else(|| anyhow!("item '{item_id}' not found"))?;
        if !item.state.is_active_failure() {
            bail!("item '{item_id}' is not an owned quarantined failure");
        }
        if !item.owner_alive(now) {
            bail!("owner window for '{item_id}' expired; ownership is never revived (it will be reaped)");
        }
        let current = item.owner.clone().or_else(|| item.submitted_by.clone());
        let handoff = new_owner.filter(|o| current.as_deref() != Some(*o));
        if handoff.is_some() {
            if item.owner_transfers >= crate::core::state::MAX_OWNER_TRANSFERS {
                bail!(
                    "'{item_id}' was already handed off {} times; the current owner must fix or cancel it",
                    item.owner_transfers
                );
            }
            item.owner_transfers += 1;
        }
        let until = item
            .owner_expires_at
            .unwrap_or(now)
            .max(now.saturating_add(ttl_secs.max(1)));
        item.owner_expires_at = Some(until);
        if new_owner.is_some() {
            item.dispatch_until = None;
        }
        if let Some(o) = handoff {
            item.owner = Some(o.to_string());
        }
        Ok(until)
    })
}

/// `(blocked item, blocking ancestor)` pairs for status/watch output.
pub fn blocked_items(paths: &MqPaths, state: &QueueState) -> Vec<(String, String)> {
    let ctx = wt::build_lease_dep_context_for_state(paths, state);
    select_batch_with_leases(&state.items, usize::MAX, &ctx).blocked
}
