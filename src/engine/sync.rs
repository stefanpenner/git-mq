use anyhow::{bail, Result};
use std::path::Path;
use std::time::Duration;

use crate::engine::config::{load_trusted_config, load_trusted_target_config};
use crate::engine::drain::{drain_once, DrainOptions};
use crate::engine::git::{GitRepo, RebaseOutcome};
use crate::engine::lock::MqPaths;
use crate::engine::proc::shell_command;
use crate::engine::store::update_state;
use crate::engine::wt;

/// Structured result of `git mq sync`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct SyncReport {
    pub status: String,
    pub target_branch: String,
    pub target_sha: String,
    pub head_sha: String,
    pub behind_before: usize,
    pub conflicted_files: Vec<String>,
    pub next_action: String,
}

/// Execute a configured shell hook (`pre_submit`, `post_land`, or `on_fail`).
pub fn run_hook(cmd: &str, cwd: &Path, env_key: &str, env_val: &str) -> Result<()> {
    run_hook_envs(cmd, cwd, &[(env_key, env_val)])
}

/// Execute a configured shell hook with multiple environment variables.
pub fn run_hook_envs(cmd: &str, cwd: &Path, envs: &[(&str, &str)]) -> Result<()> {
    run_hook_envs_clean(cmd, cwd, envs, &[])
}

/// Execute a configured shell hook with explicit environment variables and removed inherited keys.
pub fn run_hook_envs_clean(
    cmd: &str,
    cwd: &Path,
    envs: &[(&str, &str)],
    remove_envs: &[&str],
) -> Result<()> {
    let mut command = shell_command(cmd);
    command.current_dir(cwd);
    for k in remove_envs {
        command.env_remove(k);
    }
    for (k, v) in envs {
        command.env(k, v);
    }
    let status = command.status()?;
    if !status.success() {
        bail!("hook '{cmd}' failed with status {status}");
    }
    Ok(())
}

/// Execute a configured shell hook with multiple environment variables and a hard timeout.
pub fn run_hook_envs_bounded(
    cmd: &str,
    cwd: &Path,
    envs: &[(&str, &str)],
    timeout_secs: u64,
) -> Result<()> {
    let mut command = shell_command(cmd);
    command.current_dir(cwd);
    for (k, v) in envs {
        command.env(k, v);
    }
    let stem = std::env::temp_dir().join(format!("git-mq-hook-{}", std::process::id()));
    let out = crate::engine::proc::run_isolated(
        &mut command,
        &stem,
        None,
        timeout_secs.max(1),
        false,
    )?;
    if out.timed_out {
        bail!("hook '{cmd}' timed out after {timeout_secs}s");
    }
    if out.exit_code != Some(0) {
        bail!("hook '{cmd}' failed with exit {:?}", out.exit_code);
    }
    Ok(())
}

/// Spawn a configured shell hook detached in the background (non-blocking, stdio redirected to null).
pub fn spawn_hook_detached(cmd: &str, cwd: &Path, env_key: &str, env_val: &str) -> Result<()> {
    spawn_hook_detached_envs_clean(cmd, cwd, &[(env_key, env_val)], &[])
}

/// Spawn a detached background shell hook with explicit environment variables and removed inherited keys.
pub fn spawn_hook_detached_envs_clean(
    cmd: &str,
    cwd: &Path,
    envs: &[(&str, &str)],
    remove_envs: &[&str],
) -> Result<()> {
    let mut command = shell_command(cmd);
    command
        .current_dir(cwd)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    for k in remove_envs {
        command.env_remove(k);
    }
    for (k, v) in envs {
        command.env(k, v);
    }
    let _child = command.spawn()?;
    Ok(())
}

/// Resolve the newest known target SHA (preferring fetched remote tracking ref).
pub fn latest_target_sha(repo: &GitRepo, remote: Option<&str>, target_branch: &str) -> String {
    if let Some(rem) = remote {
        if let Some(sha) = repo.rev_parse_opt(&format!("refs/remotes/{rem}/{target_branch}")) {
            return sha;
        }
    }
    repo.rev_parse_opt(&format!("refs/heads/{target_branch}"))
        .unwrap_or_default()
}

/// Rebase the current clean worktree onto the latest target branch tip (or dynamic parent base
/// for managed leased worktrees created via `git mq wt`).
pub fn sync_worktree(repo: &GitRepo, local_only: bool) -> Result<SyncReport> {
    let (boot_cfg, _, remote, target_branch) = load_trusted_target_config(repo, local_only)?;
    if !repo.is_worktree_clean()? {
        bail!("working tree has uncommitted changes (commit or stash before running `git mq sync`)");
    }
    if let Some(ref rem) = remote {
        let _ = repo.fetch_queue_and_target(
            rem,
            &target_branch,
            &boot_cfg.queue.normalized_ref_prefix(),
            boot_cfg.queue.sync_queue_refs(),
        );
    }
    let (cfg, _, remote, target_branch) = load_trusted_target_config(repo, local_only)?;
    let target_sha = latest_target_sha(repo, remote.as_deref(), &target_branch);
    if target_sha.is_empty() {
        bail!("cannot resolve target branch '{target_branch}'");
    }

    // If inside a managed leased worktree, restack via `--onto` dynamic named deps + renew TTL.
    let paths = MqPaths::from_common_dir(repo.common_dir());
    if let Some(lease) = wt::find_lease_by_worktree(&paths, repo.root()) {
        return wt::sync_leased_worktree(repo, &paths, &cfg, &lease, &target_branch, &target_sha);
    }

    let behind_before = repo.commits_behind(&target_sha);
    let current_head = repo.rev_parse("HEAD")?;
    if behind_before == 0 {
        return Ok(SyncReport {
            status: "up_to_date".into(),
            target_branch,
            target_sha,
            head_sha: current_head,
            behind_before: 0,
            conflicted_files: Vec::new(),
            next_action: "Worktree is up to date with target.".into(),
        });
    }

    match repo.rebase_onto(&target_sha)? {
        RebaseOutcome::Synced { head_sha } => Ok(SyncReport {
            status: "synced".into(),
            target_branch,
            target_sha,
            head_sha,
            behind_before,
            conflicted_files: Vec::new(),
            next_action: "Worktree rebased cleanly onto target.".into(),
        }),
        RebaseOutcome::Conflict { files, stderr } => {
            let short = &target_sha[..8.min(target_sha.len())];
            let next_action = format!(
                "Rebase conflict ({}). Run `git rebase {short}` and resolve manually.",
                stderr.lines().next().unwrap_or("conflict")
            );
            Ok(SyncReport {
                status: "conflict".into(),
                target_branch,
                target_sha,
                head_sha: current_head,
                behind_before,
                conflicted_files: files,
                next_action,
            })
        }
    }
}

/// Run the continuous foreground drain loop (`git mq drain` without `--once`).
pub fn run_daemon_loop(repo: &GitRepo, paths: &MqPaths, opts: &DrainOptions) -> Result<()> {
    let (cfg, _) = load_trusted_config(
        repo,
        None,
        opts.config_override.as_deref(),
        opts.verify_cmd.as_deref(),
    )?;
    let poll = Duration::from_secs(cfg.queue.poll_secs.max(1));

    let target_branch = repo.detect_target_branch(None, &cfg.queue.target_branch)?;
    let _ = update_state(paths, repo, &target_branch, "", cfg.queue.batch_size, |st| {
        st.daemon_pid = Some(std::process::id());
        Ok(())
    });

    loop {
        if !paths.is_paused() {
            let _ = drain_once(repo, paths, opts);
        }
        std::thread::sleep(poll);
    }
}
