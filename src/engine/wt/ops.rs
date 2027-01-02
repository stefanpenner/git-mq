use anyhow::{anyhow, bail, Context, Result};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use crate::core::state::{EventRecord, ItemState, QueueState};
use crate::engine::config::{load_trusted_target_config, MqConfig};
use crate::engine::git::{GitRepo, RebaseOutcome};
use crate::engine::lock::{MqPaths, StateLock};
use crate::engine::metrics::now_unix;
use crate::engine::proc::pid_start;
use crate::engine::store::append_event;
use crate::engine::sync::{latest_target_sha, SyncReport};
use crate::engine::wt::gc::fire_on_prune;
use crate::engine::wt::lease::{
    archive_ref_name, base_ref_name, canonicalize_best_effort, find_lease_by_worktree,
    live_dependents, load_all_leases_unlocked, read_lease_unlocked, resolve_from_parent,
    resolve_lease_name_unlocked, save_lease_unlocked, validate_lease_name, would_introduce_cycle,
};
use crate::engine::wt::pool::{
    allocate_free_slot_unlocked, clean_slot_worktree, create_slot_alias_symlink,
    lease_has_own_unlanded_commits, reap_or_park_worktree_and_refs,
};
use crate::engine::wt::{
    LeaseMeta,
    DagEdge, DagNode, DagReport, LeaseState, LeasedSubmitMeta, WorktreeLease, WtNewOptions,
    WtNewReport, WtRmReport, ARCHIVE_IDX_SEQ, WT_CARD_PREFIX,
};

pub fn wt_new(repo: &GitRepo, paths: &MqPaths, opts: &WtNewOptions) -> Result<WtNewReport> {
    validate_lease_name(&opts.name)?;
    let birth = opts.pid.map(pid_start).transpose()?.flatten();
    paths.ensure_dirs()?;

    let (cfg, _, remote, target_branch) = load_trusted_target_config(repo, false)?;
    if cfg.worktrees.require_locks && opts.locks.is_empty() {
        bail!("[worktrees] require_locks = true requires at least one --lock <scope>");
    }
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    if target_sha.is_empty() {
        bail!("cannot resolve target branch '{target_branch}'");
    }

    let mut locks: Vec<String> = Vec::new();
    let mut seen_locks: HashSet<String> = HashSet::new();
    for raw in &opts.locks {
        let scope = raw.trim();
        if scope.is_empty() {
            bail!("--lock scope cannot be empty");
        }
        if seen_locks.insert(scope.to_string()) {
            locks.push(scope.to_string());
        }
    }

    let main_root = repo.main_root();
    // Register dependencies under the same lock used by the expired-lease sweep.
    let lock = StateLock::acquire_blocking(paths)?;
    crate::engine::brake::Brake::read(paths, &lock)?.admit(opts.kind)?;
    let existing = super::lease::strict_leases(paths)?;
    if !locks.is_empty() {
        for scope in &locks {
            if let Some(holder) = existing.iter().find(|l| {
                l.state != LeaseState::Reaped
                    && !l.landed
                    && l.locks.iter().any(|held| held == scope)
            }) {
                bail!(
                    "lock '{}' is already held by lease '{}' (owner={}, state={}, path={})",
                    scope,
                    holder.name,
                    holder.owner.as_deref().unwrap_or("unknown"),
                    holder.state.as_str(),
                    holder.display_path()
                );
            }
        }
    }
    if let Some(dup) = existing
        .iter()
        .find(|l| l.name == opts.name && l.state != LeaseState::Reaped)
    {
        bail!(
            "lease '{}' already exists (state={}, path={})",
            dup.name,
            dup.state.as_str(),
            dup.path
        );
    }
    if existing
        .iter()
        .any(|l| l.state != LeaseState::Reaped && l.deps.iter().any(|d| d == &opts.name))
    {
        bail!(
            "cannot create lease '{}': an existing live lease already depends on '{}'",
            opts.name,
            opts.name
        );
    }

    // Resolve --from parents and assemble deduplicated deps (from + after).
    let mut from_shas: Vec<String> = Vec::new();
    let mut from_leases: Vec<String> = Vec::new();
    let mut deps: Vec<String> = Vec::new();
    let mut seen_deps: HashSet<String> = HashSet::new();

    for p in &opts.from {
        let (sha, is_lease) = resolve_from_parent(repo, &existing, p, &target_sha)?;
        from_shas.push(sha);
        if is_lease {
            if !from_leases.contains(p) {
                from_leases.push(p.clone());
            }
            if seen_deps.insert(p.clone()) {
                deps.push(p.clone());
            }
        }
    }
    for dep in &opts.after {
        if seen_deps.insert(dep.clone()) {
            deps.push(dep.clone());
        }
    }

    if would_introduce_cycle(&existing, &opts.name, &deps) {
        bail!(
            "dependency cycle detected when creating lease '{}' with deps {:?}",
            opts.name,
            deps
        );
    }

    let allocated_slot = if opts.path.is_none() && cfg.worktrees.pool_size > 0 {
        allocate_free_slot_unlocked(&existing, &main_root, &cfg, &target_sha)
    } else {
        None
    };
    if cfg.worktrees.pool_size > 0 && !cfg.worktrees.allow_overflow && allocated_slot.is_none() {
        if opts.path.is_some() {
            bail!("--path bypasses the worktree pool and requires allow_overflow = true");
        }
        bail!(
            "worktree pool full (pool_size = {}, allow_overflow = false). Release a slot before retrying.",
            cfg.worktrees.pool_size
        );
    }

    // Determine base commit (0 -> target, 1 -> parent tip, 2+ -> clean diamond merge commit MB).
    let base_sha = match from_shas.len() {
        0 => target_sha.clone(),
        1 => from_shas[0].clone(),
        _ => repo.create_diamond_merge_base(&from_shas, &opts.name)?,
    };

    let (slot_name, wt_path) = match (&opts.path, allocated_slot) {
        (Some(p), _) if p.is_absolute() => (None, p.clone()),
        (Some(p), _) => (None, main_root.join(p)),
        (None, Some((sname, spath))) => (Some(sname), spath),
        (None, None) => (None, main_root.join(&cfg.worktrees.dir).join(&opts.name)),
    };

    if let Some(parent_dir) = wt_path.parent() {
        fs::create_dir_all(parent_dir)?;
    }
    ensure_worktrees_excluded(repo, &cfg.worktrees.dir);

    let branch = format!("wt/{}", opts.name);
    if slot_name.is_some() && wt_path.join(".git").exists() {
        clean_slot_worktree(&wt_path, cfg.worktrees.clean_ignored)
            .with_context(|| format!("failed to clean parked slot '{}'", wt_path.display()))?;
        GitRepo::run_git(&wt_path, &["checkout", "--force", "-B", &branch, &base_sha])
            .with_context(|| format!("failed to checkout '{}' in slot '{}'", opts.name, wt_path.display()))?;
    } else {
        if wt_path.exists() {
            bail!(
                "worktree path '{}' already exists (use `git mq wt adopt` to adopt an existing worktree)",
                wt_path.display()
            );
        }
        if let Some(parent_dir) = wt_path.parent() {
            fs::create_dir_all(parent_dir)?;
        }
        let wt_str = wt_path
            .to_str()
            .ok_or_else(|| anyhow!("non-utf8 worktree path"))?;
        GitRepo::add_worktree_with_backend(
            &main_root,
            cfg.worktrees.backend,
            Some(&branch),
            wt_str,
            &base_sha,
        )
        .with_context(|| format!("failed to create worktree '{}'", opts.name))?;
    }

    let canonical_path = canonicalize_best_effort(&wt_path);
    let alias_path = slot_name
        .as_deref()
        .and_then(|sname| create_slot_alias_symlink(&main_root, &cfg, &opts.name, sname));
    let base_ref = base_ref_name(&opts.name);
    repo.update_local_ref(&base_ref, &base_sha)?;

    let now = now_unix();
    let ttl = opts.ttl.unwrap_or(cfg.worktrees.default_ttl_secs).max(1);
    let owner = opts
        .owner
        .clone()
        .or_else(|| std::env::var("MQ_OWNER").ok().filter(|v| !v.trim().is_empty()))
        .unwrap_or_else(|| "agent".into());
    let session = opts
        .session
        .clone()
        .or_else(|| std::env::var("MQ_SESSION").ok().filter(|v| !v.trim().is_empty()));

    let lease = WorktreeLease {
        pid_start: birth,
        generation: super::lease::next_generation(
            &existing,
            crate::engine::ledger_io::reaped_generation_floor(paths),
            &opts.name,
        )?,
        name: opts.name.clone(),
        path: canonical_path.display().to_string(),
        branch,
        state: LeaseState::Active,
        landed: false,
        archived: false,
        from: from_leases,
        deps,
        locks,
        owner: Some(owner),
        session: session.clone(),
        origin_session: session,
        pid: opts.pid, // NEVER record git-mq's own PID!
        created_at: now,
        updated_at: now,
        expires_at: now.saturating_add(ttl),
        submitted_item_id: None,
        submitted_sha: None,
        failure_id: None,
        archive_ref: None,
        slot: slot_name,
        alias_path,
        meta: opts.meta.clone(),
    };

    save_lease_unlocked(paths, &lease)?;
    drop(lock);

    let _ = append_event(
        paths,
        &EventRecord {
            ts: now,
            kind: "wt_new".into(),
            item_id: Some(lease.name.clone()),
            slug: Some(lease.name.clone()),
            task_id: None,
            state: Some(lease.state.as_str().into()),
            batch_number: None,
            sha: Some(base_sha.clone()),
            duration_secs: None,
            detail: Some(format!("path={} ttl={}s", lease.display_path(), ttl)),
        },
    );

    let next_action = format!(
        "Work in {}, commit changes, and run `git mq submit --wait` (directly or via a watcher subagent/agent) to land or receive a <=2 KB failure card on quarantine.",
        lease.display_path()
    );
    crate::engine::metrics::record(
        &crate::engine::metrics::repo_metrics_path(&paths.root),
        &crate::engine::metrics::MetricsEvent::Worktree {
            ts: crate::engine::metrics::now_unix(),
            repo: repo.repo_name(),
            action: if opts.from.is_empty() { "new" } else { "stacked_new" }.into(),
        },
    );
    Ok(WtNewReport {
        lease,
        base_sha,
        base_ref,
        next_action,
    })
}

/// `git mq wt renew [name] [--ttl <secs>]`
pub fn wt_renew(
    repo: &GitRepo,
    paths: &MqPaths,
    name: Option<&str>,
    ttl_override: Option<u64>,
) -> Result<WorktreeLease> {
    let (cfg, _, _, _) = load_trusted_target_config(repo, false)?;
    let lease_name = match name {
        Some(n) => resolve_lease_name_unlocked(paths, n).unwrap_or_else(|| n.to_string()),
        None => find_lease_by_worktree(paths, repo.root())
            .map(|l| l.name)
            .ok_or_else(|| anyhow!("current directory is not a managed leased worktree; pass <name> explicitly"))?,
    };

    let _lock = StateLock::acquire_blocking(paths)?;
    let mut lease = read_lease_unlocked(paths, &lease_name)
        .ok_or_else(|| anyhow!("lease '{lease_name}' not found"))?;
    if lease.state != LeaseState::Active {
        bail!(
            "cannot renew lease '{}' in state '{}'",
            lease.name,
            lease.state.as_str()
        );
    }
    let now = now_unix();
    let ttl = ttl_override.unwrap_or(cfg.worktrees.default_ttl_secs).max(1);
    lease.expires_at = now.saturating_add(ttl);
    lease.updated_at = now;
    save_lease_unlocked(paths, &lease)?;
    Ok(lease)
}

/// Stamp/update first-class metadata (`group`/`goal`/`acceptance`/`activity_log`), optional
/// `owner` identity, and optional worker `pid` attachment on a lease.
pub fn wt_meta(
    repo: &GitRepo,
    paths: &MqPaths,
    name: Option<&str>,
    update: &LeaseMeta,
    owner: Option<&str>,
    pid: Option<u32>,
) -> Result<WorktreeLease> {
    let lease_name = match name {
        Some(n) => resolve_lease_name_unlocked(paths, n).unwrap_or_else(|| n.to_string()),
        None => find_lease_by_worktree(paths, repo.root())
            .map(|l| l.name)
            .ok_or_else(|| anyhow!("current directory is not a managed leased worktree; pass <name> explicitly"))?,
    };
    let _lock = StateLock::acquire_blocking(paths)?;
    let mut lease = read_lease_unlocked(paths, &lease_name)
        .ok_or_else(|| anyhow!("lease '{lease_name}' not found"))?;
    if update.group.is_some()
        && update.group != lease.meta.group
        && (lease.meta.group.is_some()
            || lease.state != LeaseState::Active
            || lease.failure_id.is_some())
    {
        bail!("cannot change group after enrollment");
    }
    if let Some(pid) = pid {
        if lease.state != LeaseState::Active
            || lease.submitted_item_id.is_some()
            || lease.failure_id.is_some()
        {
            bail!("PID attachment requires an active unsubmitted lease");
        }
        if lease.pid.is_some_and(|old| old != pid) || lease.worker_dead() {
            bail!("worker already attached to this lease");
        }
        lease.pid_start = pid_start(pid)?;
        lease.pid = Some(pid);
    }
    lease.meta.apply(update);
    if let Some(o) = owner {
        let trimmed = o.trim();
        lease.owner = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        };
    }
    lease.updated_at = now_unix();
    save_lease_unlocked(paths, &lease)?;
    Ok(lease)
}

/// Implicitly renew an active worktree lease when `git mq status` or `git mq sync` runs inside it.
pub fn auto_renew_if_active(repo: &GitRepo, paths: &MqPaths, cfg: &MqConfig) -> Result<()> {
    if !paths.leases_dir.exists() && !paths.ledger_log.exists() {
        return Ok(());
    }
    let Some(found) = find_lease_by_worktree(paths, repo.root()) else {
        return Ok(());
    };
    if found.state != LeaseState::Active {
        return Ok(());
    }
    let failure_id = {
        let _lock = StateLock::acquire_blocking(paths)?;
        let mut fid = None;
        if let Some(mut lease) = read_lease_unlocked(paths, &found.name) {
            if lease.state == LeaseState::Active && lease.generation == found.generation {
                let now = now_unix();
                let ttl = cfg.worktrees.default_ttl_secs.max(1);
                lease.expires_at = lease.expires_at.max(now.saturating_add(ttl));
                lease.updated_at = now;
                fid = lease.failure_id.clone();
                save_lease_unlocked(paths, &lease)?;
            }
        }
        fid
    };
    // Owner heartbeat: working in the worktree of your own quarantined item extends (never
    // revives) its owner window.
    if let Some(fid) = failure_id {
        let _ = crate::engine::claim::extend_owner_window(repo, paths, cfg, &fid, None, cfg.queue.owner_ttl_secs);
    }
    Ok(())
}

/// `git mq wt dag`
pub fn wt_dag(repo: &GitRepo, paths: &MqPaths) -> Result<DagReport> {
    let (cfg, _, _, target_branch) = load_trusted_target_config(repo, false)?;
    let _lock = StateLock::acquire_blocking(paths)?;
    let state: QueueState =
        crate::engine::store::strict_state(paths, repo, &target_branch, "", cfg.queue.batch_size)?;
    let leases = super::lease::strict_leases(paths)?;
    let now = now_unix();

    let by_name: HashMap<&str, &WorktreeLease> =
        leases.iter().map(|l| (l.name.as_str(), l)).collect();

    // Include all non-reaped leases, plus reaped leases referenced by a live lease.
    let mut referenced_by_live: HashSet<&str> = HashSet::new();
    for l in &leases {
        if l.state != LeaseState::Reaped {
            for d in &l.deps {
                referenced_by_live.insert(d.as_str());
            }
        }
    }

    let mut nodes = Vec::new();
    let mut edges = Vec::new();
    let mut claimable = Vec::new();
    let mut ready = Vec::new();

    for l in &leases {
        if l.state == LeaseState::Reaped && !referenced_by_live.contains(l.name.as_str()) {
            continue;
        }
        let dependents = live_dependents(&leases, &l.name);
        let expired = l.state == LeaseState::Active && (now > l.expires_at || l.worker_dead());
        let queue_state = l.submitted_item_id.as_deref().and_then(|id| {
            state
                .items
                .iter()
                .find(|i| i.id == id)
                .map(|i| i.state.label().to_string())
        });

        for d in &l.deps {
            edges.push(DagEdge {
                from: d.clone(),
                to: l.name.clone(),
            });
        }
        if l.state == LeaseState::Claimable {
            claimable.push(l.name.clone());
        }
        let all_deps_landed = l.deps.iter().all(|d| {
            by_name
                .get(d.as_str())
                .map(|dep_l| dep_l.landed)
                .unwrap_or_else(|| {
                    state
                        .items
                        .iter()
                        .any(|it| it.id == *d && matches!(it.state, ItemState::Landed))
                })
        });
        if matches!(l.state, LeaseState::Active | LeaseState::Submitted) && all_deps_landed {
            ready.push(l.name.clone());
        }

        nodes.push(DagNode {
            name: l.name.clone(),
            state: l.state,
            landed: l.landed,
            archived: l.archived,
            path: l.path.clone(),
            branch: l.branch.clone(),
            from: l.from.clone(),
            deps: l.deps.clone(),
            dependents,
            locks: l.locks.clone(),
            owner: l.owner.clone(),
            session: l.session.clone(),
            origin_session: l.origin_session.clone(),
            expires_at: l.expires_at,
            expired,
            submitted_item_id: l.submitted_item_id.clone(),
            queue_state,
            failure_id: l.failure_id.clone(),
            slot: l.slot.clone(),
            alias_path: l.alias_path.clone(),
            meta: l.meta.clone(),
        });
    }

    Ok(DagReport {
        nodes,
        edges,
        claimable,
        ready,
    })
}

/// Format a human-readable tree view of `DagReport` for TTY output.
pub fn format_dag_human(rep: &DagReport) -> String {
    if rep.nodes.is_empty() {
        return "no active worktree leases".into();
    }
    let mut lines = Vec::new();
    for n in &rep.nodes {
        let deps = if n.deps.is_empty() {
            String::new()
        } else {
            format!(" <- [{}]", n.deps.join(", "))
        };
        let owner = n
            .owner
            .as_deref()
            .map(|o| format!(" owner={o}"))
            .unwrap_or_default();
        let q = n
            .queue_state
            .as_deref()
            .map(|s| format!(" mq={s}"))
            .unwrap_or_default();
        let exp = if n.expired { " EXPIRED" } else { "" };
        let slot = n
            .slot
            .as_deref()
            .map(|s| format!(" slot={s}"))
            .unwrap_or_default();
        lines.push(format!(
            "{} [{}]{}{}{}{}{} ({})",
            n.name,
            n.state.as_str(),
            deps,
            owner,
            slot,
            q,
            exp,
            n.display_path()
        ));
    }
    if !rep.claimable.is_empty() {
        lines.push(format!("claimable: {}", rep.claimable.join(", ")));
    }
    if !rep.ready.is_empty() {
        lines.push(format!("ready: {}", rep.ready.join(", ")));
    }
    lines.join("\n")
}


pub fn wt_rm(
    repo: &GitRepo,
    paths: &MqPaths,
    name: &str,
    archive: bool,
    force: bool,
) -> Result<WtRmReport> {
    let (cfg, _, remote, target_branch) = load_trusted_target_config(repo, false)?;
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    let main_root = repo.main_root();

    let lock = StateLock::acquire_blocking(paths)?;
    let all_leases = super::lease::strict_leases(paths)?;
    let lease = all_leases
        .iter()
        .find(|l| l.name == name)
        .or_else(|| {
            name.strip_prefix(WT_CARD_PREFIX)
                .and_then(|stripped| all_leases.iter().find(|l| l.name == stripped))
        })
        .cloned()
        .ok_or_else(|| anyhow!("lease '{name}' not found"))?;
    let name = lease.name.as_str();

    if lease.state == LeaseState::Reaped {
        return Ok(WtRmReport {
            name: lease.name,
            outcome: "already_reaped".into(),
            path: lease.path,
            archive_ref: lease.archive_ref,
            archive_sha: None,
        });
    }

    // Enforce NoOrphanedLiveChild unless --force.
    let live_deps = live_dependents(&all_leases, name);
    if !live_deps.is_empty() && !force {
        bail!(
            "cannot remove lease '{}': live dependent lease(s) still reference it: [{}] (remove dependents first or pass --force)",
            name,
            live_deps.join(", ")
        );
    }

    let wt_path = PathBuf::from(&lease.path);
    let wt_exists = wt_path.exists();
    let has_work = if wt_exists && !lease.landed {
        let clean = GitRepo::is_worktree_clean_at(&wt_path).unwrap_or(false);
        let unlanded = lease_has_own_unlanded_commits(repo, &wt_path, name, &target_sha);
        !clean || unlanded
    } else {
        false
    };

    if has_work && !archive && !force {
        bail!(
            "lease '{}' has uncommitted or unlanded work in {}; pass --archive to snapshot to {} before removal, or --force to discard",
            name,
            lease.path,
            archive_ref_name(name)
        );
    }

    // Archive FIRST (NoSilentDataLoss) before deleting the worktree!
    let mut archived_ref_out = None;
    let mut archived_sha_out = None;
    if archive && wt_exists {
        let ref_name = archive_ref_name(name);
        let seq = ARCHIVE_IDX_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_index = paths
            .root
            .join(format!("archive.index.{}.{seq}", std::process::id()));
        let snap_sha = repo.create_archive_snapshot(&wt_path, &tmp_index, &ref_name, name)?;
        archived_ref_out = Some(ref_name);
        archived_sha_out = Some(snap_sha);
    }

    let parked = reap_or_park_worktree_and_refs(repo, paths, &cfg, &main_root, &lease, &target_sha);

    let outcome = if archived_ref_out.is_some() {
        "archived"
    } else if lease.landed {
        "landed"
    } else {
        "discarded"
    };

    {
        if let Some(mut cur) = read_lease_unlocked(paths, name) {
            cur.state = LeaseState::Reaped;
            cur.owner = None;
            cur.pid = None;
            cur.locks.clear();
            if let Some(ref r) = archived_ref_out {
                cur.archived = true;
                cur.archive_ref = Some(r.clone());
            }
            cur.updated_at = now_unix();
            save_lease_unlocked(paths, &cur)?;
        }
    }

    drop(lock);
    if !parked {
        fire_on_prune(&cfg, &main_root, &lease.path, name, outcome);
    }

    let _ = append_event(
        paths,
        &EventRecord {
            ts: now_unix(),
            kind: "wt_rm".into(),
            item_id: Some(name.to_string()),
            slug: Some(name.to_string()),
            task_id: None,
            state: Some(LeaseState::Reaped.as_str().into()),
            batch_number: None,
            sha: archived_sha_out.clone(),
            duration_secs: None,
            detail: Some(format!("outcome={outcome}")),
        },
    );

    crate::engine::metrics::record(
        &crate::engine::metrics::repo_metrics_path(&paths.root),
        &crate::engine::metrics::MetricsEvent::Worktree {
            ts: crate::engine::metrics::now_unix(),
            repo: repo.repo_name(),
            action: if outcome == "archived" { "archive" } else { "prune" }.into(),
        },
    );
    Ok(WtRmReport {
        name: name.to_string(),
        outcome: outcome.into(),
        path: lease.path,
        archive_ref: archived_ref_out,
        archive_sha: archived_sha_out,
    })
}

/// Validate and gather leased worktree metadata when `git mq submit` runs inside a leased worktree.
pub fn prepare_leased_submit(
    repo: &GitRepo,
    paths: &MqPaths,
    head_sha: &str,
    explicit_branch: Option<&str>,
) -> Result<Option<LeasedSubmitMeta>> {
    let Some(lease) = super::lease::strict_leases(paths)?.into_iter().find(|l| {
        l.state != LeaseState::Reaped
            && canonicalize_best_effort(std::path::Path::new(&l.path)) == repo.root()
    }) else {
        return Ok(None);
    };
    if let Some(br) = explicit_branch {
        if br != lease.branch && br != "HEAD" {
            // User explicitly submitted some unrelated branch from this directory; do not hijack lease.
            return Ok(None);
        }
    }

    match lease.state {
        LeaseState::Active => {}
        LeaseState::Submitted => {
            bail!(
                "worktree lease '{}' is already submitted (item {}); wait for drain or claim if quarantined",
                lease.name,
                lease.submitted_item_id.as_deref().unwrap_or("unknown")
            );
        }
        LeaseState::Claimable => {
            bail!(
                "worktree lease '{}' is claimable; claim it first with `git mq claim {}`",
                lease.name,
                lease.name
            );
        }
        LeaseState::Reaped => return Ok(None),
    }

    let base_ref = base_ref_name(&lease.name);
    let base_sha = repo.rev_parse_opt(&base_ref).ok_or_else(|| {
        anyhow!(
            "missing cut-point ref '{base_ref}' for lease '{}'; run `git mq sync` to re-anchor",
            lease.name
        )
    })?;

    if !repo.is_ancestor(&base_sha, head_sha) {
        let short_base = &base_sha[..8.min(base_sha.len())];
        bail!(
            "worktree '{}' HEAD is not a descendant of {base_ref} ({short_base}); run `git mq sync` before submitting",
            lease.name
        );
    }

    if repo.has_merge_commits(&base_sha, head_sha)? {
        bail!(
            "worktree '{}' contains merge commits in {base_ref}..HEAD; run `git mq sync` to linearize before submitting",
            lease.name
        );
    }

    Ok(Some(LeasedSubmitMeta {
        generation: lease.generation,
        lease_name: lease.name,
        base_sha,
        deps: lease.deps,
        owner: lease.owner,
        session: lease.session.or(lease.origin_session),
        replaces_failure_id: lease.failure_id,
    }))
}

/// Rebase a leased worktree via `git rebase --onto <new_base> refs/mq/base/<name>`,
/// resolving named `--from` parents dynamically (live tip if active, target if landed;
/// rebuilding ephemeral diamond merge-base if 2+ parents), updating `refs/mq/base/<name>`,
/// and auto-renewing TTL.
pub fn sync_leased_worktree(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    lease: &WorktreeLease,
    target_branch: &str,
    target_sha: &str,
) -> Result<SyncReport> {
    let all_leases = load_all_leases_unlocked(paths);
    let new_base = if lease.from.is_empty() {
        target_sha.to_string()
    } else if lease.from.len() == 1 {
        resolve_from_parent(repo, &all_leases, &lease.from[0], target_sha)?.0
    } else {
        let mut parent_shas = Vec::new();
        for p in &lease.from {
            let (sha, _) = resolve_from_parent(repo, &all_leases, p, target_sha)?;
            if !parent_shas.contains(&sha) {
                parent_shas.push(sha);
            }
        }
        if parent_shas.len() == 1 {
            parent_shas[0].clone()
        } else {
            repo.create_diamond_merge_base(&parent_shas, &lease.name)?
        }
    };

    let base_ref = base_ref_name(&lease.name);
    let current_head = repo.rev_parse("HEAD")?;
    let old_base = repo
        .rev_parse_opt(&base_ref)
        .or_else(|| repo.merge_base(&new_base, &current_head))
        .unwrap_or_else(|| new_base.clone());

    let behind_before = repo.commits_behind(&new_base);
    let base_aligned = repo.is_ancestor(&old_base, &current_head);

    if old_base == new_base && base_aligned && behind_before == 0 {
        let _ = auto_renew_if_active(repo, paths, cfg);
        return Ok(SyncReport {
            status: "up_to_date".into(),
            target_branch: target_branch.to_string(),
            target_sha: new_base,
            head_sha: current_head,
            behind_before: 0,
            conflicted_files: Vec::new(),
            next_action: format!("Leased worktree '{}' is up to date.", lease.name),
        });
    }

    match repo.rebase_onto_cutpoint(&new_base, &old_base)? {
        RebaseOutcome::Synced { head_sha } => {
            repo.update_local_ref(&base_ref, &new_base)?;
            let _ = auto_renew_if_active(repo, paths, cfg);
            Ok(SyncReport {
                status: "synced".into(),
                target_branch: target_branch.to_string(),
                target_sha: new_base,
                head_sha,
                behind_before,
                conflicted_files: Vec::new(),
                next_action: format!(
                    "Leased worktree '{}' restacked cleanly and updated {base_ref}.",
                    lease.name
                ),
            })
        }
        RebaseOutcome::Conflict { files, stderr } => {
            let _ = auto_renew_if_active(repo, paths, cfg);
            let short = &new_base[..8.min(new_base.len())];
            let next_action = format!(
                "Rebase conflict ({}). Resolve on {short} and re-run `git mq sync`.",
                stderr.lines().next().unwrap_or("conflict")
            );
            Ok(SyncReport {
                status: "conflict".into(),
                target_branch: target_branch.to_string(),
                target_sha: new_base,
                head_sha: current_head,
                behind_before,
                conflicted_files: files,
                next_action,
            })
        }
    }
}

/// Ensure a repo-relative worktrees directory (default `.worktrees`) is ignored
/// in `<common_dir>/info/exclude` so `git mq wt new` never dirties root `main`.
fn ensure_worktrees_excluded(repo: &GitRepo, worktrees_dir: &str) {
    let trimmed = worktrees_dir.trim().trim_start_matches("./").trim_end_matches('/');
    if trimmed.is_empty()
        || std::path::Path::new(trimmed).is_absolute()
        || trimmed.starts_with("..")
    {
        return;
    }
    let exclude_path = repo.common_dir().join("info").join("exclude");
    if let Some(parent) = exclude_path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let existing = fs::read_to_string(&exclude_path).unwrap_or_default();
    let entry = format!("{trimmed}/");
    let already = existing.lines().any(|line| {
        let l = line.trim().trim_start_matches('/');
        l == trimmed || l == entry
    });
    if already {
        return;
    }
    let mut updated = existing;
    if !updated.is_empty() && !updated.ends_with('\n') {
        updated.push('\n');
    }
    updated.push_str(&entry);
    updated.push('\n');
    let _ = fs::write(&exclude_path, updated);
}

#[cfg(test)]
mod ergonomics_tests {
    use super::*;
    use crate::engine::sync::latest_target_sha;

    #[test]
    fn strict_pool_requires_a_lock_and_never_creates_overflow() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        GitRepo::run_git(root, &["init", "-b", "main"]).unwrap();
        GitRepo::run_git(root, &["config", "user.name", "Test"]).unwrap();
        GitRepo::run_git(root, &["config", "user.email", "test@example.com"]).unwrap();
        fs::write(
            root.join(".mq.toml"),
            "[worktrees]\nrequire_locks = true\nallow_overflow = false\npool_size = 1\n",
        ).unwrap();
        GitRepo::run_git(root, &["add", ".mq.toml"]).unwrap();
        GitRepo::run_git(root, &["commit", "-m", "strict pool"]).unwrap();
        let repo = GitRepo::discover(root).unwrap();
        let paths = MqPaths::from_common_dir(repo.common_dir());
        let mut opts = WtNewOptions {
            name: "first".into(),
            kind: Default::default(),
            from: vec![],
            after: vec![],
            locks: vec![],
            path: None,
            ttl: None,
            owner: None,
            session: None,
            pid: None,
            meta: Default::default(),
        };
        let create = |opts: &WtNewOptions| wt_new(&repo, &paths, opts);
        assert!(create(&opts).unwrap_err().to_string().contains("--lock"));
        opts.locks = vec!["   ".into()];
        assert!(create(&opts).unwrap_err().to_string().contains("--lock"));
        opts.locks = vec!["one".into()];
        assert_eq!(create(&opts).unwrap().lease.slot.as_deref(), Some("wt-slot-1"));
        opts.name = "second".into();
        opts.locks = vec!["two".into()];
        assert!(create(&opts).unwrap_err().to_string().contains("pool full"));
        assert!(!root.join(".worktrees/second").exists());
        opts.path = Some(root.join("other"));
        assert!(create(&opts).unwrap_err().to_string().contains("--path"));
        assert!(!root.join("other").exists());
        assert_eq!(super::super::lease::strict_leases(&paths).unwrap().len(), 1);
    }

    #[test]
    fn ensure_worktrees_excluded_is_idempotent_and_skips_absolute_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        GitRepo::run_git(root, &["init", "-b", "main"]).unwrap();
        let repo = GitRepo::discover(root).unwrap();

        ensure_worktrees_excluded(&repo, ".worktrees");
        ensure_worktrees_excluded(&repo, ".worktrees/");
        ensure_worktrees_excluded(&repo, "/tmp/external-wt");

        let exclude = fs::read_to_string(repo.common_dir().join("info/exclude")).unwrap();
        assert_eq!(exclude.lines().filter(|l| *l == ".worktrees/").count(), 1);
        assert!(!exclude.contains("/tmp/external-wt"));
    }

    #[test]
    fn latest_target_sha_prefers_local_main_when_strictly_ahead_of_origin() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        GitRepo::run_git(root, &["init", "-b", "main"]).unwrap();
        GitRepo::run_git(root, &["config", "user.name", "Test"]).unwrap();
        GitRepo::run_git(root, &["config", "user.email", "test@example.com"]).unwrap();
        fs::write(root.join("a.txt"), "1").unwrap();
        GitRepo::run_git(root, &["add", "a.txt"]).unwrap();
        GitRepo::run_git(root, &["commit", "-m", "c1"]).unwrap();
        let c1 = GitRepo::run_git(root, &["rev-parse", "HEAD"]).unwrap().trim().to_string();

        // Simulate origin/main stuck at c1 while local main advances to c2.
        GitRepo::run_git(root, &["update-ref", "refs/remotes/origin/main", &c1]).unwrap();
        fs::write(root.join("a.txt"), "2").unwrap();
        GitRepo::run_git(root, &["commit", "-am", "c2"]).unwrap();
        let c2 = GitRepo::run_git(root, &["rev-parse", "HEAD"]).unwrap().trim().to_string();

        let repo = GitRepo::discover(root).unwrap();
        assert_eq!(latest_target_sha(&repo, Some("origin"), "main"), c2);

        // When origin/main is strictly ahead of local main, prefer origin/main.
        GitRepo::run_git(root, &["update-ref", "refs/remotes/origin/main", &c2]).unwrap();
        GitRepo::run_git(root, &["reset", "--hard", &c1]).unwrap();
        assert_eq!(latest_target_sha(&repo, Some("origin"), "main"), c2);
    }
}
