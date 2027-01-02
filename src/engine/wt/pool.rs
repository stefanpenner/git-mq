use anyhow::Result;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::engine::config::MqConfig;
use crate::engine::git::GitRepo;
use crate::engine::lock::MqPaths;
use crate::engine::metrics::now_unix;
use crate::engine::wt::lease::{base_ref_name, canonicalize_best_effort, wt_card_id};
use crate::engine::wt::{LeaseState, WorktreeLease};

/// Check if a worktree path matches any `[worktrees] protect` entry (basename or relative path).
pub(super) fn is_protected_worktree(wt_path: &Path, main_root: &Path, protect: &[String]) -> bool {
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

pub(super) fn is_internal_or_root_worktree(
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


pub(super) fn is_worktree_recently_modified(wt_path: &Path, grace_secs: u64) -> bool {
    if grace_secs == 0 {
        return false;
    }
    let Ok(git_dir_raw) = GitRepo::run_git(wt_path, &["rev-parse", "--git-dir"]) else {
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

pub(super) fn unique_lease_name(existing: &[WorktreeLease], base: &str) -> String {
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


pub(super) fn lease_has_own_unlanded_commits(
    repo: &GitRepo,
    wt_path: &Path,
    lease_name: &str,
    target_sha: &str,
) -> bool {
    if !GitRepo::has_unlanded_commits_at(wt_path, target_sha) {
        return false;
    }
    if let Some(base_sha) = repo.rev_parse_opt(&base_ref_name(lease_name)) {
        if !GitRepo::has_unlanded_commits_at(wt_path, &base_sha) {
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

pub(super) fn is_pool_slot_path(wt_path: &Path, main_root: &Path, cfg: &MqConfig) -> bool {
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
    suffix.parse::<usize>().is_ok_and(|idx| {
        (1..=cfg.worktrees.pool_size).contains(&idx) && name == slot_name_for_index(cfg, idx)
    })
}

pub(super) fn allocate_free_slot_unlocked(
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
            if GitRepo::run_git(&slot_path, &["rev-parse", "--is-inside-work-tree"]).is_err() {
                continue;
            }
            let clean = GitRepo::is_worktree_clean_at(&slot_path).unwrap_or(false);
            let unlanded =
                !target_sha.is_empty() && GitRepo::has_unlanded_commits_at(&slot_path, target_sha);
            if !clean || unlanded {
                continue;
            }
        }
        return Some((slot_name, slot_path));
    }
    None
}

pub(super) fn clean_slot_worktree(wt_path: &Path, clean_ignored: bool) -> Result<()> {
    GitRepo::run_git(wt_path, &["reset", "--hard"])?;
    let clean_flag = if clean_ignored { "-fdx" } else { "-fd" };
    GitRepo::run_git(wt_path, &["clean", clean_flag])?;
    Ok(())
}

#[cfg(unix)]
pub(super) fn create_slot_alias_symlink(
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
pub(super) fn create_slot_alias_symlink(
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
        let _ = GitRepo::run_git(main_root, &["branch", "-D", &lease.branch]);
    }
    let card_id = wt_card_id(&lease.name);
    let _ = crate::engine::ledger_io::remove_failure_card_locked(paths, &card_id);
    let _ = crate::engine::ledger_io::remove_local_claim_locked(paths, &card_id);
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
        && GitRepo::run_git(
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

pub(super) fn reap_or_park_worktree_and_refs(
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

pub(super) fn remove_worktree_and_refs(
    repo: &GitRepo,
    paths: &MqPaths,
    main_root: &Path,
    lease: &WorktreeLease,
) {
    let wt_path = Path::new(&lease.path);
    if wt_path.exists() {
        if let Some(s) = wt_path.to_str() {
            let _ = GitRepo::run_git(main_root, &["worktree", "remove", "--force", s]);
        }
        if wt_path.exists() {
            let _ = fs::remove_dir_all(wt_path);
        }
        let _ = GitRepo::run_git(main_root, &["worktree", "prune", "--expire", "now"]);
    }
    clean_lease_refs(repo, paths, main_root, lease);
}
