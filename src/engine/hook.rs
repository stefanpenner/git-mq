use anyhow::{bail, Context, Result};
use serde::Serialize;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use crate::engine::config::{load_trusted_config, DirectPushPolicy, MqConfig};
use crate::engine::git::GitRepo;
use crate::engine::lock::{DrainLock, FastLaneLock, MqPaths};

pub const MANAGED_MARKER: &str = "# managed-by: git-mq";
pub const PRE_PUSH_SHIM: &str =
    "#!/bin/sh\n# managed-by: git-mq\nexec git-mq hook pre-push \"$@\"\n";
pub const PRE_COMMIT_SHIM: &str =
    "#!/bin/sh\n# managed-by: git-mq\nexec git-mq hook pre-commit \"$@\"\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PrePushHookStatus {
    Installed,
    Missing,
    Unmanaged,
}

impl PrePushHookStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Installed => "installed",
            Self::Missing => "missing",
            Self::Unmanaged => "unmanaged",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HookInstallReport {
    pub status: String,
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrePushDecision {
    Allow,
    Block(String),
}

pub fn pre_push_hook_path(repo: &GitRepo) -> PathBuf {
    repo.common_dir().join("hooks").join("pre-push")
}

pub fn pre_commit_hook_path(repo: &GitRepo) -> PathBuf {
    repo.common_dir().join("hooks").join("pre-commit")
}

fn hook_status_at(path: &Path) -> PrePushHookStatus {
    if fs::symlink_metadata(path).is_err() {
        return PrePushHookStatus::Missing;
    }
    match fs::read_to_string(path) {
        Ok(content) if content.contains(MANAGED_MARKER) => PrePushHookStatus::Installed,
        _ => PrePushHookStatus::Unmanaged,
    }
}

pub fn pre_push_hook_status(repo: &GitRepo) -> PrePushHookStatus {
    hook_status_at(&pre_push_hook_path(repo))
}

pub fn pre_commit_hook_status(repo: &GitRepo) -> PrePushHookStatus {
    hook_status_at(&pre_commit_hook_path(repo))
}

fn install_hook_at(path: &Path, shim: &str, name: &str, force: bool) -> Result<HookInstallReport> {
    let already_managed = match fs::symlink_metadata(path) {
        Ok(_) => match fs::read_to_string(path) {
            Ok(content) if content.contains(MANAGED_MARKER) => true,
            _ => {
                if !force {
                    bail!(
                        "{name} hook already exists at {} and is not managed by git-mq (pass --force to overwrite)",
                        path.display()
                    );
                }
                false
            }
        },
        Err(_) => false,
    };

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create hooks directory {}", parent.display()))?;
    }

    fs::write(path, shim)
        .with_context(|| format!("failed to write {name} hook {}", path.display()))?;
    set_executable(path)?;

    Ok(HookInstallReport {
        status: if already_managed {
            "already_installed".into()
        } else {
            "installed".into()
        },
        path: path.display().to_string(),
    })
}

pub fn install_pre_push_hook(repo: &GitRepo, force: bool) -> Result<HookInstallReport> {
    install_hook_at(&pre_push_hook_path(repo), PRE_PUSH_SHIM, "pre-push", force)
}

pub fn install_pre_commit_hook(repo: &GitRepo, force: bool) -> Result<HookInstallReport> {
    install_hook_at(
        &pre_commit_hook_path(repo),
        PRE_COMMIT_SHIM,
        "pre-commit",
        force,
    )
}

fn uninstall_hook_at(path: &Path, name: &str) -> Result<HookInstallReport> {
    if fs::symlink_metadata(path).is_err() {
        return Ok(HookInstallReport {
            status: "not_installed".into(),
            path: path.display().to_string(),
        });
    }
    let content = fs::read_to_string(path).unwrap_or_default();
    if !content.contains(MANAGED_MARKER) {
        bail!(
            "refusing to remove {name} hook at {}: not managed by git-mq",
            path.display()
        );
    }
    fs::remove_file(path)
        .with_context(|| format!("failed to remove {name} hook {}", path.display()))?;

    Ok(HookInstallReport {
        status: "uninstalled".into(),
        path: path.display().to_string(),
    })
}

pub fn uninstall_pre_push_hook(repo: &GitRepo) -> Result<HookInstallReport> {
    uninstall_hook_at(&pre_push_hook_path(repo), "pre-push")
}

pub fn uninstall_pre_commit_hook(repo: &GitRepo) -> Result<HookInstallReport> {
    uninstall_hook_at(&pre_commit_hook_path(repo), "pre-commit")
}

/// Evaluate Git's `pre-push` hook stdin lines and return Allow or Block(message).
pub fn run_pre_push_from_stdin(
    repo: &GitRepo,
    paths: &MqPaths,
    remote: &str,
    url: Option<&str>,
) -> Result<PrePushDecision> {
    let mut buf = String::new();
    io::stdin().read_to_string(&mut buf)?;
    evaluate_pre_push(repo, paths, remote, url, &buf)
}

pub fn evaluate_pre_push(
    repo: &GitRepo,
    paths: &MqPaths,
    remote: &str,
    _url: Option<&str>,
    stdin_payload: &str,
) -> Result<PrePushDecision> {
    let remote_refs: Vec<&str> = stdin_payload
        .lines()
        .filter_map(|line| {
            let mut parts = line.split_whitespace();
            let _local_ref = parts.next()?;
            let _local_sha = parts.next()?;
            let remote_ref = parts.next()?;
            Some(remote_ref)
        })
        .collect();

    if remote_refs.is_empty() {
        return Ok(PrePushDecision::Allow);
    }

    let (cfg, target_branch) = load_hook_config_and_target(repo, remote)?;

    // Rule 2: never block other remotes or non-target refs (refs/mq/*, feature branches, tags).
    if remote != cfg.queue.remote {
        return Ok(PrePushDecision::Allow);
    }
    let target_ref = format!("refs/heads/{target_branch}");
    if !remote_refs.iter().any(|r| *r == target_ref) {
        return Ok(PrePushDecision::Allow);
    }

    // Rule 3: explicit Allow policy passes everything through.
    if cfg.queue.direct_push == DirectPushPolicy::Allow {
        return Ok(PrePushDecision::Allow);
    }

    let drain_held = DrainLock::is_held(paths);
    let fast_lane_held = FastLaneLock::is_held(paths);

    // Rule 4: authorized drainer/fast-lane/speculative push
    // (GIT_MQ_INTERNAL_PUSH=1 + matching canonical MQ worktree paired with its live OS flock).
    if env_is_one("GIT_MQ_INTERNAL_PUSH")
        && is_authorized_internal_push(repo, &cfg, paths, drain_held, fast_lane_held)
    {
        return Ok(PrePushDecision::Allow);
    }

    // Rule 5: emergency force override, idle break-glass, or BlockDuringDrain.
    if env_is_one("GIT_MQ_FORCE_DIRECT_PUSH") {
        return Ok(PrePushDecision::Allow);
    }

    let allow_idle_direct = env_is_one("GIT_MQ_ALLOW_DIRECT_PUSH")
        || cfg.queue.direct_push == DirectPushPolicy::BlockDuringDrain;
    if allow_idle_direct {
        if drain_held || fast_lane_held {
            return Ok(PrePushDecision::Block(format!(
                "git-mq: direct push to '{remote}/{target_branch}' blocked while an active drain holds DrainLock or FastLaneLock.\n\
                 Queue your commit with `git mq submit` (or pass `GIT_MQ_FORCE_DIRECT_PUSH=1` to override)."
            )));
        }
        return Ok(PrePushDecision::Allow);
    }

    // Rule 6: default Block without break-glass.
    Ok(PrePushDecision::Block(format!(
        "git-mq: direct push to '{remote}/{target_branch}' is blocked (direct_push = \"block\").\n\
         Run `git mq submit` to land through the merge queue (or `GIT_MQ_ALLOW_DIRECT_PUSH=1` for idle break-glass)."
    )))
}

fn load_hook_config_and_target(repo: &GitRepo, remote: &str) -> Result<(MqConfig, String)> {
    let boot_cfg = load_trusted_config(repo, None, None, None)
        .map(|(c, _)| c)
        .unwrap_or_default();

    let detect_rem: Option<String> = if repo.has_remote(&boot_cfg.queue.remote) {
        Some(boot_cfg.queue.remote.clone())
    } else if repo.has_remote(remote) {
        Some(remote.to_string())
    } else {
        None
    };

    let initial_target =
        repo.detect_target_branch(detect_rem.as_deref(), &boot_cfg.queue.target_branch)?;

    // Prefer `.mq.toml` from the trusted target branch ref (remote tracking ref first, then local
    // target branch) so a candidate branch cannot weaken `direct_push` in its working tree.
    let mut cfg = boot_cfg;
    let candidate_refs = [
        format!("refs/remotes/{}/{initial_target}", cfg.queue.remote),
        format!("refs/heads/{initial_target}"),
    ];
    for ref_name in &candidate_refs {
        if let Some(sha) = repo.rev_parse_opt(ref_name) {
            if repo.show_file(&sha, ".mq.toml")?.is_some() {
                let (trusted, _) = load_trusted_config(repo, Some(&sha), None, None)?;
                cfg = trusted;
                break;
            }
        }
    }

    let final_rem = if repo.has_remote(&cfg.queue.remote) {
        Some(cfg.queue.remote.as_str())
    } else {
        detect_rem.as_deref()
    };
    let target_branch = repo.detect_target_branch(final_rem, &cfg.queue.target_branch)?;
    Ok((cfg, target_branch))
}

fn canonical_paths_eq(a: &Path, b: &Path) -> bool {
    match (fs::canonicalize(a).ok(), fs::canonicalize(b).ok()) {
        (Some(lhs), Some(rhs)) => lhs == rhs,
        _ => false,
    }
}

/// Pair each internal MQ worktree strictly with the OS flock that guards it:
/// - `default_worktree` / `cfg.worktree.path` and `speculative_worktree` require `DrainLock`.
/// - `fast_lane_worktree` requires `FastLaneLock`.
fn is_authorized_internal_push(
    repo: &GitRepo,
    cfg: &MqConfig,
    paths: &MqPaths,
    drain_held: bool,
    fast_lane_held: bool,
) -> bool {
    let cur = repo.root();
    if drain_held {
        let primary = expected_mq_worktree_path(repo, cfg, paths);
        if canonical_paths_eq(cur, &primary)
            || canonical_paths_eq(cur, &paths.speculative_worktree)
        {
            return true;
        }
    }
    if fast_lane_held && canonical_paths_eq(cur, &paths.fast_lane_worktree) {
        return true;
    }
    false
}

fn expected_mq_worktree_path(repo: &GitRepo, cfg: &MqConfig, paths: &MqPaths) -> PathBuf {
    let raw = cfg.worktree.path.trim();
    if raw.is_empty() {
        return paths.default_worktree.clone();
    }
    let p = PathBuf::from(raw);
    if p.is_absolute() {
        p
    } else if repo.common_dir().file_name().and_then(|s| s.to_str()) == Some(".git") {
        repo.common_dir()
            .parent()
            .map(|root| root.join(&p))
            .unwrap_or_else(|| repo.root().join(&p))
    } else {
        repo.root().join(&p)
    }
}

/// Evaluate Git's `pre-commit` hook and block automated agents from committing directly
/// onto the target branch in the primary root checkout.
pub fn evaluate_pre_commit(repo: &GitRepo) -> Result<PrePushDecision> {
    evaluate_pre_commit_with_flags(repo, is_agent_env(), env_is_one("MQ_ALLOW_ROOT_COMMIT"))
}

pub fn evaluate_pre_commit_with_flags(
    repo: &GitRepo,
    is_agent: bool,
    allow_override: bool,
) -> Result<PrePushDecision> {
    if allow_override || !is_agent {
        return Ok(PrePushDecision::Allow);
    }
    // Linked worktrees (`git mq wt new`, `.git/mq/worktree`) have `.git` as a file, not a dir.
    if !repo.root().join(".git").is_dir() {
        return Ok(PrePushDecision::Allow);
    }
    let (_cfg, target_branch) = load_hook_config_and_target(repo, "origin")?;
    let Ok(cur) = repo.current_branch() else {
        // Detached HEAD commits are permitted.
        return Ok(PrePushDecision::Allow);
    };
    if cur == target_branch {
        return Ok(PrePushDecision::Block(format!(
            "git-mq: agent commits directly on '{target_branch}' in the primary root checkout are blocked.\n\
             Create a leased worktree instead: `git mq wt new <slug> --owner <agent>`\n\
             (Or set `MQ_ALLOW_ROOT_COMMIT=1` to override intentionally.)"
        )));
    }
    Ok(PrePushDecision::Allow)
}

fn is_agent_env() -> bool {
    const VARS: &[&str] = &[
        "ANTIGRAVITY_AGENT",
        "MQ_SESSION",
        "CODEX_CI",
        "CODEX_THREAD_ID",
        "CLAUDECODE",
        "CLAUDE_CODE_ENTRYPOINT",
        "GROK_CLI",
        "CURSOR_AGENT",
    ];
    VARS.iter()
        .any(|name| std::env::var(name).map(|v| !v.trim().is_empty()).unwrap_or(false))
        || env_is_one("MQ_GUARD_ROOT_COMMIT")
}

fn env_is_one(name: &str) -> bool {
    std::env::var(name).map(|v| v.trim() == "1").unwrap_or(false)
}

#[cfg(unix)]
fn set_executable(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o755))
        .with_context(|| format!("failed to chmod 0755 {}", path.display()))
}

#[cfg(not(unix))]
fn set_executable(_path: &Path) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn init_repo_with_worktree(dir: &Path) -> GitRepo {
        fs::create_dir_all(dir).unwrap();
        let status = std::process::Command::new("git")
            .current_dir(dir)
            .args(["init", "-q"])
            .status()
            .unwrap();
        assert!(status.success());
        GitRepo::discover(dir).unwrap()
    }

    #[test]
    fn internal_push_authorization_pairs_each_mq_worktree_with_its_lock() {
        let tmp = TempDir::new().unwrap();
        let common = tmp.path().join("common.git");
        fs::create_dir_all(&common).unwrap();
        let paths = MqPaths::from_common_dir(&common);
        paths.ensure_dirs().unwrap();
        let cfg = MqConfig::default();

        let primary_repo = init_repo_with_worktree(&paths.default_worktree);
        let spec_repo = init_repo_with_worktree(&paths.speculative_worktree);
        let fast_repo = init_repo_with_worktree(&paths.fast_lane_worktree);
        let other_repo = init_repo_with_worktree(&tmp.path().join("user-wt"));

        // Primary and speculative worktrees require DrainLock.
        assert!(is_authorized_internal_push(&primary_repo, &cfg, &paths, true, false));
        assert!(is_authorized_internal_push(&spec_repo, &cfg, &paths, true, false));
        assert!(!is_authorized_internal_push(&primary_repo, &cfg, &paths, false, true));
        assert!(!is_authorized_internal_push(&spec_repo, &cfg, &paths, false, true));

        // Fast-lane worktree requires FastLaneLock (not merely DrainLock).
        assert!(is_authorized_internal_push(&fast_repo, &cfg, &paths, false, true));
        assert!(is_authorized_internal_push(&fast_repo, &cfg, &paths, true, true));
        assert!(!is_authorized_internal_push(&fast_repo, &cfg, &paths, true, false));
        assert!(!is_authorized_internal_push(&fast_repo, &cfg, &paths, false, false));

        // Unrelated user worktrees are never authorized, even when both locks are held.
        assert!(!is_authorized_internal_push(&other_repo, &cfg, &paths, true, true));
    }
}
