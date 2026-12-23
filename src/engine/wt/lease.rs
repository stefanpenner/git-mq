use anyhow::{anyhow, bail, Result};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use crate::core::scheduler::LeaseDepContext;
use crate::core::state::QueueItem;
use crate::engine::git::GitRepo;
use crate::engine::lock::{write_atomic, MqPaths};
use crate::engine::wt::{
    LeaseState, WorktreeLease, ARCHIVE_REF_PREFIX, BASE_REF_PREFIX, WT_CARD_PREFIX,
};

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

pub(super) fn resolve_lease_name_unlocked(paths: &MqPaths, name: &str) -> Option<String> {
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

pub(super) fn sanitize_lease_name(raw: &str) -> String {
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
    strict_leases(paths).unwrap_or_default()
}

pub(crate) fn strict_leases(paths: &MqPaths) -> Result<Vec<WorktreeLease>> {
    let mut leases = Vec::new();
    if paths.leases_dir.try_exists()? {
        for entry in fs::read_dir(&paths.leases_dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) == Some("json") {
                let lease: WorktreeLease = serde_json::from_slice(&fs::read(&path)?)?;
                validate_lease_name(&lease.name)?;
                if paths.lease_path(&lease.name) != path {
                    bail!("lease name mismatch at {}", path.display());
                }
                leases.push(lease);
            }
        }
    }
    leases.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(leases)
}

pub fn read_lease_unlocked(paths: &MqPaths, name: &str) -> Option<WorktreeLease> {
    let p = paths.lease_path(name);
    let raw = fs::read_to_string(p).ok()?;
    serde_json::from_str(&raw).ok()
}

pub(crate) fn save_lease_unlocked(paths: &MqPaths, lease: &WorktreeLease) -> Result<()> {
    fs::create_dir_all(&paths.leases_dir)?;
    let bytes = serde_json::to_vec_pretty(lease)?;
    write_atomic(&paths.lease_path(&lease.name), &bytes)
}

pub(super) fn canonicalize_best_effort(p: &Path) -> PathBuf {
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

/// Build the full [`LeaseDepContext`] for a [`crate::core::state::QueueState`], combining live
/// worktree leases on disk with persisted `--replaces` tombstones (`state.replacements`).
pub fn build_lease_dep_context_for_state(
    paths: &MqPaths,
    state: &crate::core::state::QueueState,
) -> LeaseDepContext {
    let mut ctx = build_lease_dep_context(paths, &state.items);
    ctx.replacements = state.replacements.clone();
    ctx
}

/// Check whether adding `name -> new_deps` introduces any cycle in the lease dependency DAG.
pub(super) fn would_introduce_cycle(leases: &[WorktreeLease], name: &str, new_deps: &[String]) -> bool {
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
pub(super) fn resolve_from_parent(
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
                    if let Ok(head) = GitRepo::run_git(p, &["rev-parse", "--verify", "HEAD"]) {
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
                    if let Ok(head) = GitRepo::run_git(p, &["rev-parse", "--verify", "HEAD"]) {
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

pub(super) fn next_generation(existing: &[WorktreeLease], name: &str) -> Result<u64> {
    existing
        .iter()
        .find(|l| l.name == name)
        .map_or(0, |l| l.generation)
        .checked_add(1)
        .ok_or_else(|| anyhow!("lease generation overflow"))
}
