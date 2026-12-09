use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use crate::core::failure::{
    FailureReport, CARD_KIND_ABANDONED_WORKTREE,
};
use crate::core::scheduler::LeaseDepContext;
use crate::core::state::{EventRecord, ItemState, QuarantineReason, QueueItem, QueueState};
use crate::engine::config::{load_trusted_target_config, MqConfig};
use crate::engine::daemon::{
    append_event, latest_target_sha, load_state, now_unix, run_hook_envs, SyncReport,
};
use crate::engine::git::{
    has_unlanded_commits_at, is_worktree_clean_at, run_git, GitRepo, LinkedWorktreeInfo,
    RebaseOutcome,
};
use crate::engine::lock::{write_atomic, MqPaths, StateLock};

pub const BASE_REF_PREFIX: &str = "refs/mq/base/";
pub const ARCHIVE_REF_PREFIX: &str = "refs/mq/archived/";
pub const WT_CARD_PREFIX: &str = "wt-";
/// Grace window (5 minutes) during which recently-touched unmanaged worktrees are skipped by `wt adopt --scan`.
pub const ACTIVE_WORKTREE_GRACE_SECS: u64 = 300;

static ARCHIVE_IDX_SEQ: AtomicU64 = AtomicU64::new(0);

/// 4-state worktree lease lifecycle matching `formal/tla/WorktreeLease.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseState {
    Active,
    Submitted,
    Claimable,
    Reaped,
}

impl LeaseState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Submitted => "submitted",
            Self::Claimable => "claimable",
            Self::Reaped => "reaped",
        }
    }
}

/// Persisted metadata for a managed worktree lease at `<git-common-dir>/mq/leases/<name>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeLease {
    pub name: String,
    pub path: String,
    pub branch: String,
    pub state: LeaseState,
    #[serde(default)]
    pub landed: bool,
    #[serde(default)]
    pub archived: bool,
    #[serde(default)]
    pub from: Vec<String>,
    #[serde(default)]
    pub deps: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    pub created_at: u64,
    pub updated_at: u64,
    pub expires_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_path: Option<String>,
}

impl WorktreeLease {
    pub fn display_path(&self) -> &str {
        self.alias_path.as_deref().unwrap_or(&self.path)
    }
}

/// Options for `git mq wt new`.
#[derive(Debug, Clone)]
pub struct WtNewOptions {
    pub name: String,
    pub from: Vec<String>,
    pub after: Vec<String>,
    pub path: Option<PathBuf>,
    pub ttl: Option<u64>,
    pub owner: Option<String>,
    pub session: Option<String>,
    pub pid: Option<u32>,
}

/// Structured result of `git mq wt new`.
#[derive(Debug, Clone, Serialize)]
pub struct WtNewReport {
    pub lease: WorktreeLease,
    pub base_sha: String,
    pub base_ref: String,
    pub next_action: String,
}

/// Structured result of `git mq wt rm`.
#[derive(Debug, Clone, Serialize)]
pub struct WtRmReport {
    pub name: String,
    pub outcome: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_sha: Option<String>,
}

/// Node in `git mq wt dag`.
#[derive(Debug, Clone, Serialize)]
pub struct DagNode {
    pub name: String,
    pub state: LeaseState,
    pub landed: bool,
    pub archived: bool,
    pub path: String,
    pub branch: String,
    pub from: Vec<String>,
    pub deps: Vec<String>,
    pub dependents: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_session: Option<String>,
    pub expires_at: u64,
    pub expired: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_path: Option<String>,
}

impl DagNode {
    pub fn display_path(&self) -> &str {
        self.alias_path.as_deref().unwrap_or(&self.path)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DagEdge {
    pub from: String,
    pub to: String,
}

/// Structured output of `git mq wt dag`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct DagReport {
    pub nodes: Vec<DagNode>,
    pub edges: Vec<DagEdge>,
    pub claimable: Vec<String>,
    pub ready: Vec<String>,
}

/// Structured output of `git mq wt adopt --scan`.
#[derive(Debug, Clone, Serialize)]
pub struct AdoptScanReport {
    pub pruned: Vec<String>,
    pub reaped: Vec<String>,
    pub adopted_claimable: Vec<String>,
    pub skipped: Vec<String>,
}

/// Metadata extracted for `submit` when running inside a leased worktree.
#[derive(Debug, Clone)]
pub struct LeasedSubmitMeta {
    pub lease_name: String,
    pub base_sha: String,
    pub deps: Vec<String>,
    pub owner: Option<String>,
    pub session: Option<String>,
    pub replaces_failure_id: Option<String>,
}

pub fn base_ref_name(lease_name: &str) -> String {
    format!("{BASE_REF_PREFIX}{lease_name}")
}

pub fn archive_ref_name(lease_name: &str) -> String {
    format!("{ARCHIVE_REF_PREFIX}{lease_name}")
}

pub fn wt_card_id(name: &str) -> String {
    if name.starts_with(WT_CARD_PREFIX) {
        name.to_string()
    } else {
        format!("{WT_CARD_PREFIX}{name}")
    }
}

/// Match a card or lease query against a failure report's `(item_id, lease_id)`,
/// accepting either bare lease names or `wt-`-prefixed card IDs without double-prefixing.
pub fn matches_card_or_lease(item_id: &str, lease_id: Option<&str>, query: &str) -> bool {
    if item_id == query || lease_id == Some(query) {
        return true;
    }
    if let Some(lid) = lease_id {
        if wt_card_id(query) == item_id || wt_card_id(lid) == query {
            return true;
        }
    }
    false
}

fn resolve_lease_name_unlocked(paths: &MqPaths, name: &str) -> Option<String> {
    if read_lease_unlocked(paths, name).is_some() {
        return Some(name.to_string());
    }
    if let Some(stripped) = name.strip_prefix(WT_CARD_PREFIX) {
        if read_lease_unlocked(paths, stripped).is_some() {
            return Some(stripped.to_string());
        }
    }
    None
}

/// Validate a lease name so it is safe as both a filename and a git ref component.
pub fn validate_lease_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 64 {
        bail!("invalid lease name '{name}': must be 1..=64 ASCII characters");
    }
    if name.starts_with('.') || name.starts_with('-') || name.ends_with('.') || name.ends_with(".lock") {
        bail!("invalid lease name '{name}': cannot start with '.'/'-' or end with '.'/'.lock'");
    }
    if name.contains("..") {
        bail!("invalid lease name '{name}': cannot contain '..'");
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    {
        bail!("invalid lease name '{name}': only [A-Za-z0-9._-] are allowed");
    }
    Ok(())
}

fn sanitize_lease_name(raw: &str) -> String {
    let mut out = String::new();
    for c in raw.chars() {
        if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
            out.push(c);
        } else if !out.ends_with('-') {
            out.push('-');
        }
    }
    let trimmed = out.trim_matches(|c| c == '-' || c == '.');
    let mut s: String = if trimmed.is_empty() {
        "wt".into()
    } else {
        trimmed.chars().take(48).collect()
    };
    while s.contains("..") {
        s = s.replace("..", "-");
    }
    if s.ends_with(".lock") {
        s.push_str("-wt");
    }
    s
}

/// Read all persisted leases without acquiring `StateLock` (caller holds `StateLock` or reads snapshot).
pub fn load_all_leases_unlocked(paths: &MqPaths) -> Vec<WorktreeLease> {
    if !paths.leases_dir.exists() {
        return Vec::new();
    }
    let mut leases = Vec::new();
    let Ok(rd) = fs::read_dir(&paths.leases_dir) else {
        return Vec::new();
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        if let Ok(raw) = fs::read_to_string(&p) {
            if let Ok(lease) = serde_json::from_str::<WorktreeLease>(&raw) {
                leases.push(lease);
            }
        }
    }
    leases.sort_by(|a, b| a.name.cmp(&b.name));
    leases
}

pub fn read_lease_unlocked(paths: &MqPaths, name: &str) -> Option<WorktreeLease> {
    let p = paths.lease_path(name);
    let raw = fs::read_to_string(p).ok()?;
    serde_json::from_str(&raw).ok()
}

fn save_lease_unlocked(paths: &MqPaths, lease: &WorktreeLease) -> Result<()> {
    fs::create_dir_all(&paths.leases_dir)?;
    let bytes = serde_json::to_vec_pretty(lease)?;
    write_atomic(&paths.lease_path(&lease.name), &bytes)
}

fn canonicalize_best_effort(p: &Path) -> PathBuf {
    fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

/// Find the non-reaped lease whose worktree path matches `wt_root`, if any.
pub fn find_lease_by_worktree(paths: &MqPaths, wt_root: &Path) -> Option<WorktreeLease> {
    if !paths.leases_dir.exists() {
        return None;
    }
    let target = canonicalize_best_effort(wt_root);
    load_all_leases_unlocked(paths).into_iter().find(|l| {
        l.state != LeaseState::Reaped && canonicalize_best_effort(Path::new(&l.path)) == target
    })
}

/// Return names of all non-`Reaped` leases that list `lease_name` in their `deps`.
pub fn live_dependents(leases: &[WorktreeLease], lease_name: &str) -> Vec<String> {
    leases
        .iter()
        .filter(|l| l.state != LeaseState::Reaped && l.deps.iter().any(|d| d == lease_name))
        .map(|l| l.name.clone())
        .collect()
}

/// Build the `LeaseDepContext` used by `scheduler::select_batch_with_leases` and `check_dep_respect`.
pub fn build_lease_dep_context(paths: &MqPaths, items: &[QueueItem]) -> LeaseDepContext {
    let mut ctx = LeaseDepContext::default();
    let leases = load_all_leases_unlocked(paths);
    if leases.is_empty() {
        return ctx;
    }
    for lease in &leases {
        if lease.landed {
            ctx.landed_leases.insert(lease.name.clone());
            if let Some(ref item_id) = lease.submitted_item_id {
                ctx.lease_to_item.insert(lease.name.clone(), item_id.clone());
            }
            continue;
        }
        match lease.state {
            LeaseState::Submitted => {
                if let Some(ref item_id) = lease.submitted_item_id {
                    ctx.lease_to_item.insert(lease.name.clone(), item_id.clone());
                } else {
                    ctx.pending_leases.insert(lease.name.clone());
                }
            }
            LeaseState::Active => {
                // An Active lease whose submission is quarantined (owner fixing it) resolves to that
                // item, so dependents are *blocked* on the owned failure (StackOwnership.tla).
                match lease.failure_id.as_ref().filter(|fid| items.iter().any(|i| &i.id == *fid)) {
                    Some(fid) => {
                        ctx.lease_to_item.insert(lease.name.clone(), fid.clone());
                    }
                    None => {
                        ctx.pending_leases.insert(lease.name.clone());
                    }
                }
            }
            LeaseState::Claimable => {
                // If claimable due to a quarantined MQ submission, map to that quarantined item_id
                // so already-queued dependents see it as their blocking ancestor. If claimable due to TTL expiry
                // (never submitted), hold dependents in Queued (`pending_leases`).
                if let Some(ref item_id) = lease.submitted_item_id {
                    if items.iter().any(|i| &i.id == item_id) {
                        ctx.lease_to_item.insert(lease.name.clone(), item_id.clone());
                    } else {
                        ctx.pending_leases.insert(lease.name.clone());
                    }
                } else {
                    ctx.pending_leases.insert(lease.name.clone());
                }
            }
            LeaseState::Reaped => {
                // Discarded without landing; if there was a submitted item, leave resolution to items.
                if let Some(ref item_id) = lease.submitted_item_id {
                    ctx.lease_to_item.insert(lease.name.clone(), item_id.clone());
                }
            }
        }
    }
    ctx
}

/// Check whether adding `name -> new_deps` introduces any cycle in the lease dependency DAG.
fn would_introduce_cycle(leases: &[WorktreeLease], name: &str, new_deps: &[String]) -> bool {
    if new_deps.iter().any(|d| d == name) {
        return true;
    }
    let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
    for l in leases {
        if l.state != LeaseState::Reaped {
            adj.insert(l.name.as_str(), l.deps.iter().map(String::as_str).collect());
        }
    }
    adj.insert(name, new_deps.iter().map(String::as_str).collect());

    // DFS from `name`: if `name` is reachable again, or any reachable node cycles, reject.
    fn dfs<'a>(
        curr: &'a str,
        adj: &HashMap<&'a str, Vec<&'a str>>,
        visiting: &mut HashSet<&'a str>,
        visited: &mut HashSet<&'a str>,
    ) -> bool {
        if !visiting.insert(curr) {
            return true;
        }
        if let Some(neighbors) = adj.get(curr) {
            for &next in neighbors {
                if !visited.contains(next) && dfs(next, adj, visiting, visited) {
                    return true;
                }
            }
        }
        visiting.remove(curr);
        visited.insert(curr);
        false
    }

    let mut visiting = HashSet::new();
    let mut visited = HashSet::new();
    dfs(name, &adj, &mut visiting, &mut visited)
}

/// Resolve a `--from <parent>` name to its current commit SHA:
/// - Active / Claimable: live HEAD of its worktree (falling back to branch tip)
/// - Submitted: `submitted_sha` (or live worktree HEAD / branch tip)
/// - Reaped & landed: `target_sha`
/// - Reaped & !landed: error
/// - Not a lease: resolve as a git rev if valid (with `is_lease = false`)
fn resolve_from_parent(
    repo: &GitRepo,
    leases: &[WorktreeLease],
    parent: &str,
    target_sha: &str,
) -> Result<(String, bool)> {
    if let Some(lease) = leases.iter().find(|l| l.name == parent) {
        if lease.landed {
            return Ok((target_sha.to_string(), true));
        }
        match lease.state {
            LeaseState::Active | LeaseState::Claimable => {
                let p = Path::new(&lease.path);
                if p.exists() {
                    if let Ok(head) = run_git(p, &["rev-parse", "--verify", "HEAD"]) {
                        return Ok((head.trim().to_string(), true));
                    }
                }
                let sha = repo
                    .rev_parse_opt(&lease.branch)
                    .ok_or_else(|| anyhow!("cannot resolve tip of parent lease '{parent}'"))?;
                Ok((sha, true))
            }
            LeaseState::Submitted => {
                if let Some(ref sha) = lease.submitted_sha {
                    return Ok((sha.clone(), true));
                }
                let p = Path::new(&lease.path);
                if p.exists() {
                    if let Ok(head) = run_git(p, &["rev-parse", "--verify", "HEAD"]) {
                        return Ok((head.trim().to_string(), true));
                    }
                }
                let sha = repo
                    .rev_parse_opt(&lease.branch)
                    .ok_or_else(|| anyhow!("cannot resolve submitted tip of parent lease '{parent}'"))?;
                Ok((sha, true))
            }
            LeaseState::Reaped => {
                bail!("parent lease '{parent}' was discarded without landing");
            }
        }
    } else if let Some(sha) = repo.rev_parse_opt(parent) {
        Ok((sha, false))
    } else {
        bail!("unknown parent lease or revision '{parent}'");
    }
}

/// `git mq wt new <name>`
pub fn wt_new(repo: &GitRepo, paths: &MqPaths, opts: &WtNewOptions) -> Result<WtNewReport> {
    validate_lease_name(&opts.name)?;
    paths.ensure_dirs()?;

    let (cfg, _, remote, target_branch) = load_trusted_target_config(repo, false)?;
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    if target_sha.is_empty() {
        bail!("cannot resolve target branch '{target_branch}'");
    }

    let main_root = repo.main_root();
    let _pool_lock = if cfg.worktrees.pool_size > 0 && opts.path.is_none() {
        Some(StateLock::acquire_blocking(paths)?)
    } else {
        None
    };

    let existing = load_all_leases_unlocked(paths);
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

    // Determine base commit (0 -> target, 1 -> parent tip, 2+ -> clean diamond merge commit MB).
    let base_sha = match from_shas.len() {
        0 => target_sha.clone(),
        1 => from_shas[0].clone(),
        _ => repo.create_diamond_merge_base(&from_shas, &opts.name)?,
    };

    let allocated_slot = if opts.path.is_none() && cfg.worktrees.pool_size > 0 {
        allocate_free_slot_unlocked(&existing, &main_root, &cfg, &target_sha)
    } else {
        None
    };

    let (slot_name, wt_path) = match (&opts.path, allocated_slot) {
        (Some(p), _) if p.is_absolute() => (None, p.clone()),
        (Some(p), _) => (None, main_root.join(p)),
        (None, Some((sname, spath))) => (Some(sname), spath),
        (None, None) => (None, main_root.join(&cfg.worktrees.dir).join(&opts.name)),
    };

    let branch = format!("wt/{}", opts.name);
    if slot_name.is_some() && wt_path.join(".git").exists() {
        clean_slot_worktree(&wt_path, cfg.worktrees.clean_ignored)
            .with_context(|| format!("failed to clean parked slot '{}'", wt_path.display()))?;
        run_git(&wt_path, &["checkout", "--force", "-B", &branch, &base_sha])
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
        run_git(
            &main_root,
            &["worktree", "add", "-B", &branch, wt_str, &base_sha],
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
        name: opts.name.clone(),
        path: canonical_path.display().to_string(),
        branch,
        state: LeaseState::Active,
        landed: false,
        archived: false,
        from: from_leases,
        deps,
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
    };

    {
        let _lock = if _pool_lock.is_none() {
            Some(StateLock::acquire_blocking(paths)?)
        } else {
            None
        };
        // Re-check uniqueness under lock.
        if let Some(dup) = read_lease_unlocked(paths, &lease.name) {
            if dup.state != LeaseState::Reaped {
                bail!("lease '{}' was created concurrently", lease.name);
            }
        }
        save_lease_unlocked(paths, &lease)?;
    }
    drop(_pool_lock);

    let _ = append_event(
        paths,
        &EventRecord {
            ts: now,
            kind: "wt_new".into(),
            item_id: Some(lease.name.clone()),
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

/// Implicitly renew an active worktree lease when `git mq status` or `git mq sync` runs inside it.
pub fn auto_renew_if_active(repo: &GitRepo, paths: &MqPaths, cfg: &MqConfig) -> Result<()> {
    if !paths.leases_dir.exists() {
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
            if lease.state == LeaseState::Active {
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
        let _ = crate::engine::daemon::extend_owner_window(repo, paths, cfg, &fid, None, cfg.queue.owner_ttl_secs);
    }
    Ok(())
}

/// `git mq wt dag`
pub fn wt_dag(repo: &GitRepo, paths: &MqPaths) -> Result<DagReport> {
    let (cfg, _, _, target_branch) = load_trusted_target_config(repo, false)?;
    let state: QueueState = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
    let leases = load_all_leases_unlocked(paths);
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
        let expired = l.state == LeaseState::Active
            && (now > l.expires_at || l.pid.is_some_and(|pid| !is_pid_alive(pid)));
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

/// Check if a worktree path matches any `[worktrees] protect` entry (basename or relative path).
fn is_protected_worktree(wt_path: &Path, main_root: &Path, protect: &[String]) -> bool {
    let wt_canon = canonicalize_best_effort(wt_path);
    let main_canon = canonicalize_best_effort(main_root);
    let basename = wt_canon
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    let rel = wt_canon
        .strip_prefix(&main_canon)
        .ok()
        .map(|p| p.to_string_lossy().replace('\\', "/"));

    for entry in protect {
        let trimmed = entry.trim().trim_start_matches("./").trim_end_matches('/');
        if trimmed.is_empty() {
            continue;
        }
        if basename == trimmed {
            return true;
        }
        if let Some(ref r) = rel {
            if r == trimmed {
                return true;
            }
        }
        let candidate = if Path::new(trimmed).is_absolute() {
            PathBuf::from(trimmed)
        } else {
            main_canon.join(trimmed)
        };
        if canonicalize_best_effort(&candidate) == wt_canon {
            return true;
        }
    }
    false
}

fn is_internal_or_root_worktree(
    wt_path: &Path,
    main_root: &Path,
    paths: &MqPaths,
    cfg: &MqConfig,
) -> bool {
    let wt_canon = canonicalize_best_effort(wt_path);
    if wt_canon == canonicalize_best_effort(main_root) {
        return true;
    }
    if wt_canon == canonicalize_best_effort(&paths.default_worktree) {
        return true;
    }
    if !cfg.worktree.path.trim().is_empty() {
        let configured = Path::new(&cfg.worktree.path);
        let cfg_abs = if configured.is_absolute() {
            configured.to_path_buf()
        } else {
            main_root.join(configured)
        };
        if wt_canon == canonicalize_best_effort(&cfg_abs) {
            return true;
        }
    }
    false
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

    let head = run_git(&target_canon, &["rev-parse", "--verify", "HEAD"])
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
    let _ = run_git(&main_root, &["worktree", "prune", "--expire", "now"]);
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

        let head = run_git(&canon, &["rev-parse", "--verify", "HEAD"])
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

        let clean = is_worktree_clean_at(&canon).unwrap_or(false);
        let unlanded = has_unlanded_commits_at(&canon, &target_sha);
        if is_pool_slot_path(&canon, &main_root, &cfg) && clean && !unlanded {
            skipped.push(wt_display);
            continue;
        }
        if clean && !unlanded {
            let wt_str = canon.to_str().unwrap_or(&wt_display);
            let _ = run_git(&main_root, &["worktree", "remove", "--force", wt_str]);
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

fn is_worktree_recently_modified(wt_path: &Path, grace_secs: u64) -> bool {
    if grace_secs == 0 {
        return false;
    }
    let Ok(git_dir_raw) = run_git(wt_path, &["rev-parse", "--git-dir"]) else {
        return false;
    };
    let gd_raw = PathBuf::from(git_dir_raw.trim());
    let git_dir = if gd_raw.is_absolute() {
        gd_raw
    } else {
        wt_path.join(gd_raw)
    };
    let now = SystemTime::now();
    for entry in ["index", "HEAD"] {
        let p = git_dir.join(entry);
        if let Ok(meta) = fs::metadata(&p) {
            if let Ok(mtime) = meta.modified() {
                match now.duration_since(mtime) {
                    Ok(age) if age.as_secs() < grace_secs => return true,
                    Err(_) => return true, // future mtime -> treat as active
                    _ => {}
                }
            }
        }
    }
    false
}

fn unique_lease_name(existing: &[WorktreeLease], base: &str) -> String {
    if !existing
        .iter()
        .any(|l| l.name == base && l.state != LeaseState::Reaped)
    {
        return base.to_string();
    }
    for i in 2..1000 {
        let cand = format!("{base}-{i}");
        if !existing
            .iter()
            .any(|l| l.name == cand && l.state != LeaseState::Reaped)
        {
            return cand;
        }
    }
    format!("{base}-{}", now_unix())
}

/// `git mq wt rm <name> [--archive] [--force]`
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

    let all_leases = load_all_leases_unlocked(paths);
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
        let clean = is_worktree_clean_at(&wt_path).unwrap_or(false);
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
        let _lock = StateLock::acquire_blocking(paths)?;
        if let Some(mut cur) = read_lease_unlocked(paths, name) {
            cur.state = LeaseState::Reaped;
            cur.owner = None;
            cur.pid = None;
            if let Some(ref r) = archived_ref_out {
                cur.archived = true;
                cur.archive_ref = Some(r.clone());
            }
            cur.updated_at = now_unix();
            save_lease_unlocked(paths, &cur)?;
        }
    }

    if !parked {
        fire_on_prune(&cfg, &main_root, &lease.path, name, outcome);
    }

    let _ = append_event(
        paths,
        &EventRecord {
            ts: now_unix(),
            kind: "wt_rm".into(),
            item_id: Some(name.to_string()),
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
    let Some(lease) = find_lease_by_worktree(paths, repo.root()) else {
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
        lease_name: lease.name,
        base_sha,
        deps: lease.deps,
        owner: lease.owner,
        session: lease.session.or(lease.origin_session),
        replaces_failure_id: lease.failure_id,
    }))
}

/// Transition lease `Active -> Submitted` (clearing `owner`: 1 Lease = 1 Deliverable).
pub fn mark_lease_submitted(
    repo: &GitRepo,
    paths: &MqPaths,
    lease_name: &str,
    item_id: &str,
    sha: &str,
) -> Result<()> {
    let _lock = StateLock::acquire_blocking(paths)?;
    if let Some(mut lease) = read_lease_unlocked(paths, lease_name) {
        lease.state = LeaseState::Submitted;
        lease.owner = None;
        lease.pid = None;
        lease.submitted_item_id = Some(item_id.to_string());
        lease.submitted_sha = Some(sha.to_string());
        lease.failure_id = None;
        lease.updated_at = now_unix();
        save_lease_unlocked(paths, &lease)?;
    }
    let card_id = wt_card_id(lease_name);
    let _ = fs::remove_file(paths.failure_path(&card_id));
    repo.delete_local_ref(&format!("refs/mq/claimed/{card_id}"));
    Ok(())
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

/// Sweep expired `Active` leases at the start of each drain cycle:
/// - Empty (clean & 0 unlanded commits) AND no live dependents -> auto-reap + `on_prune`.
/// - Otherwise -> transition `Active -> Claimable`, write `<=2 KB` abandoned card, fire `on_abandon`.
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
            let clean = is_worktree_clean_at(wt_path).unwrap_or(false);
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
                    kind: "wt_reaped_expired".into(),
                    item_id: Some(lease.name.clone()),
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
                    kind: "wt_abandoned".into(),
                    item_id: Some(updated.name.clone()),
                    batch_number: None,
                    sha: None,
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
            let clean = is_worktree_clean_at(wt_path).unwrap_or(false);
            let wt_head = run_git(wt_path, &["rev-parse", "--verify", "HEAD"])
                .ok()
                .map(|s| s.trim().to_string());
            let head_matches = wt_head.as_deref() == lease.submitted_sha.as_deref()
                || wt_head.as_deref() == Some(item.sha.as_str())
                || !has_unlanded_commits_at(wt_path, target_sha);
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

fn lease_has_own_unlanded_commits(
    repo: &GitRepo,
    wt_path: &Path,
    lease_name: &str,
    target_sha: &str,
) -> bool {
    if !has_unlanded_commits_at(wt_path, target_sha) {
        return false;
    }
    if let Some(base_sha) = repo.rev_parse_opt(&base_ref_name(lease_name)) {
        if !has_unlanded_commits_at(wt_path, &base_sha) {
            return false;
        }
    }
    true
}

fn effective_slot_prefix(cfg: &MqConfig) -> &str {
    let p = cfg.worktrees.slot_prefix.trim();
    if p.is_empty() {
        "wt-slot-"
    } else {
        p
    }
}

fn slot_name_for_index(cfg: &MqConfig, idx: usize) -> String {
    format!("{}{idx}", effective_slot_prefix(cfg))
}

fn is_pool_slot_path(wt_path: &Path, main_root: &Path, cfg: &MqConfig) -> bool {
    if cfg.worktrees.pool_size == 0 {
        return false;
    }
    let dir_canon = canonicalize_best_effort(&main_root.join(&cfg.worktrees.dir));
    let wt_canon = canonicalize_best_effort(wt_path);
    let Some(parent) = wt_canon.parent() else {
        return false;
    };
    if parent != dir_canon {
        return false;
    }
    let Some(name) = wt_canon.file_name().and_then(|s| s.to_str()) else {
        return false;
    };
    let Some(suffix) = name.strip_prefix(effective_slot_prefix(cfg)) else {
        return false;
    };
    suffix
        .parse::<usize>()
        .is_ok_and(|idx| (1..=cfg.worktrees.pool_size).contains(&idx))
}

fn allocate_free_slot_unlocked(
    existing: &[WorktreeLease],
    main_root: &Path,
    cfg: &MqConfig,
    target_sha: &str,
) -> Option<(String, PathBuf)> {
    for idx in 1..=cfg.worktrees.pool_size {
        let slot_name = slot_name_for_index(cfg, idx);
        let slot_path = main_root.join(&cfg.worktrees.dir).join(&slot_name);
        let slot_canon = canonicalize_best_effort(&slot_path);
        let in_use = existing.iter().any(|l| {
            l.state != LeaseState::Reaped
                && (l.slot.as_deref() == Some(slot_name.as_str())
                    || canonicalize_best_effort(Path::new(&l.path)) == slot_canon)
        });
        if in_use {
            continue;
        }
        if slot_path.exists() {
            if !slot_path.join(".git").exists() {
                continue;
            }
            if run_git(&slot_path, &["rev-parse", "--is-inside-work-tree"]).is_err() {
                continue;
            }
            let clean = is_worktree_clean_at(&slot_path).unwrap_or(false);
            let unlanded =
                !target_sha.is_empty() && has_unlanded_commits_at(&slot_path, target_sha);
            if !clean || unlanded {
                continue;
            }
        }
        return Some((slot_name, slot_path));
    }
    None
}

fn clean_slot_worktree(wt_path: &Path, clean_ignored: bool) -> Result<()> {
    run_git(wt_path, &["reset", "--hard"])?;
    let clean_flag = if clean_ignored { "-fdx" } else { "-fd" };
    run_git(wt_path, &["clean", clean_flag])?;
    Ok(())
}

#[cfg(unix)]
fn create_slot_alias_symlink(
    main_root: &Path,
    cfg: &MqConfig,
    lease_name: &str,
    slot_name: &str,
) -> Option<String> {
    if lease_name == slot_name {
        return None;
    }
    let dir_canon = canonicalize_best_effort(&main_root.join(&cfg.worktrees.dir));
    let alias = dir_canon.join(lease_name);
    if is_pool_slot_path(&alias, main_root, cfg) {
        return None;
    }
    if let Ok(meta) = fs::symlink_metadata(&alias) {
        if meta.file_type().is_symlink() {
            let points_to_slot = fs::read_link(&alias)
                .ok()
                .and_then(|t| t.to_str().map(|s| s.starts_with(effective_slot_prefix(cfg))))
                .unwrap_or(false);
            if points_to_slot {
                let _ = fs::remove_file(&alias);
            } else {
                return None;
            }
        } else {
            return None;
        }
    }
    std::os::unix::fs::symlink(slot_name, &alias)
        .ok()
        .map(|()| alias.display().to_string())
}

#[cfg(not(unix))]
fn create_slot_alias_symlink(
    _main_root: &Path,
    _cfg: &MqConfig,
    _lease_name: &str,
    _slot_name: &str,
) -> Option<String> {
    None
}

fn remove_slot_alias_symlink(lease: &WorktreeLease) {
    let Some(ref alias) = lease.alias_path else {
        return;
    };
    let p = Path::new(alias);
    if fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_symlink()) {
        let _ = fs::remove_file(p);
    }
}

fn clean_lease_refs(repo: &GitRepo, paths: &MqPaths, main_root: &Path, lease: &WorktreeLease) {
    remove_slot_alias_symlink(lease);
    repo.delete_local_ref(&base_ref_name(&lease.name));
    if lease.branch.starts_with("wt/") {
        let _ = run_git(main_root, &["branch", "-D", &lease.branch]);
    }
    let card_id = wt_card_id(&lease.name);
    let _ = fs::remove_file(paths.failure_path(&card_id));
    repo.delete_local_ref(&format!("refs/mq/claimed/{card_id}"));
}

fn park_slot_and_clean_refs(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    main_root: &Path,
    lease: &WorktreeLease,
    target_sha: &str,
) -> bool {
    let wt_path = Path::new(&lease.path);
    if target_sha.is_empty() || !wt_path.join(".git").exists() {
        return false;
    }
    let ok = clean_slot_worktree(wt_path, cfg.worktrees.clean_ignored).is_ok()
        && run_git(
            wt_path,
            &["checkout", "--detach", "--force", target_sha],
        )
        .is_ok();
    if !ok {
        return false;
    }
    clean_lease_refs(repo, paths, main_root, lease);
    true
}

fn reap_or_park_worktree_and_refs(
    repo: &GitRepo,
    paths: &MqPaths,
    cfg: &MqConfig,
    main_root: &Path,
    lease: &WorktreeLease,
    target_sha: &str,
) -> bool {
    if lease.slot.is_some()
        && is_pool_slot_path(Path::new(&lease.path), main_root, cfg)
        && park_slot_and_clean_refs(repo, paths, cfg, main_root, lease, target_sha)
    {
        return true;
    }
    remove_worktree_and_refs(repo, paths, main_root, lease);
    false
}

fn remove_worktree_and_refs(
    repo: &GitRepo,
    paths: &MqPaths,
    main_root: &Path,
    lease: &WorktreeLease,
) {
    let wt_path = Path::new(&lease.path);
    if wt_path.exists() {
        if let Some(s) = wt_path.to_str() {
            let _ = run_git(main_root, &["worktree", "remove", "--force", s]);
        }
        if wt_path.exists() {
            let _ = fs::remove_dir_all(wt_path);
        }
        let _ = run_git(main_root, &["worktree", "prune", "--expire", "now"]);
    }
    clean_lease_refs(repo, paths, main_root, lease);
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
    let wt_path = Path::new(&lease.path);
    let head_sha = if wt_path.exists() {
        run_git(wt_path, &["rev-parse", "--verify", "HEAD"])
            .map(|s| s.trim().to_string())
            .unwrap_or_default()
    } else {
        repo.rev_parse_opt(&lease.branch).unwrap_or_default()
    };

    let commits: Vec<String> = if wt_path.exists() && !base_sha.is_empty() && !head_sha.is_empty() {
        let range = format!("{base_sha}..{head_sha}");
        run_git(wt_path, &["log", "--oneline", "-n", "10", &range])
            .map(|s| s.lines().map(ToOwned::to_owned).collect())
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    let diff_stat = if wt_path.exists() {
        let dirty_stat = run_git(wt_path, &["status", "--short"])
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let commit_stat = if !base_sha.is_empty() && !head_sha.is_empty() && base_sha != head_sha {
            let range = format!("{base_sha}..{head_sha}");
            run_git(wt_path, &["diff", "--stat", &range])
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

fn fire_on_prune(cfg: &MqConfig, main_root: &Path, wt_path: &str, lease_id: &str, outcome: &str) {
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

#[cfg(unix)]
fn is_pid_alive(pid: u32) -> bool {
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(not(unix))]
fn is_pid_alive(_pid: u32) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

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
