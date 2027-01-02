//! Bounded autonomous failure dispatcher (`git mq fix`) driven by `[fixer]` in `.mq.toml`.

use anyhow::{Context, Result};
use serde::Serialize;
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::core::failure::FailureReport;
use crate::engine::claim::claim_failure;
use crate::engine::config::load_trusted_target_config;
use crate::engine::git::GitRepo;
use crate::engine::store::load_failures;
use crate::engine::lock::{write_file_ensuring_dir, MqPaths};
use crate::engine::metrics::{self, MetricsEvent};
use crate::engine::proc::{is_pid_alive, shell_command};
use crate::engine::wt::{wt_new, WtNewOptions};

#[derive(Debug, Clone, Default)]
pub struct FixOptions {
    pub item_id: Option<String>,
    pub background: bool,
    pub dry_run: bool,
    pub force: bool,
    pub local_only: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct FixReport {
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    pub next_action: String,
}

/// Release only the claim acquired by this dispatch, even if a later worker
/// has already taken over. Background wrappers inherit this responsibility.
struct FixClaim<'a> {
    repo: &'a GitRepo,
    item_id: String,
    name: String,
    sha: String,
    remote: Option<String>,
}

fn process_path(repo: &GitRepo, sha: &str) -> PathBuf {
    repo.common_dir()
        .join("mq/fixers")
        .join(format!("{sha}.process"))
}

impl FixClaim<'_> {
    fn track(&self, pid: u32) -> Result<()> {
        let birth = super::proc::pid_start(pid)?;
        super::lock::write_atomic(
            &process_path(self.repo, &self.sha),
            &serde_json::to_vec(&(pid, birth))?,
        )
    }
}

/// An explicit human claim has only a TTL. Local fixer claims also have a
/// process identity, keyed by claim commit so we cannot expire a successor.
pub(super) fn crashed(repo: &GitRepo, lease: &super::claim::ClaimLease) -> bool {
    if lease.owner != "git-mq-fix" {
        return false;
    }
    let Some((pid, birth)) = fs::read(process_path(repo, &lease.lease_sha))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
    else {
        return false;
    };
    super::proc::pid_dead(pid, birth)
}

impl Drop for FixClaim<'_> {
    fn drop(&mut self) {
        if self.sha.is_empty() {
            return;
        }
        if let Some(rem) = &self.remote {
            let _ = GitRepo::run_git(
                self.repo.root(),
                &[
                    "push",
                    &format!("--force-with-lease={}:{}", self.name, self.sha),
                    rem,
                    &format!(":{}", self.name),
                ],
            );
            let _ = GitRepo::run_git(
                self.repo.common_dir(),
                &["update-ref", "-d", &self.name, &self.sha],
            );
        } else {
            let paths = MqPaths::from_common_dir(self.repo.common_dir());
            if let Ok(_lock) = crate::engine::lock::StateLock::acquire_blocking(&paths) {
                let _ = crate::engine::ledger_io::release_local_claim_if_matching_locked(
                    &paths,
                    &self.item_id,
                    &self.sha,
                );
            }
            let _ = GitRepo::run_git(
                self.repo.common_dir(),
                &["update-ref", "-d", &self.name, &self.sha],
            );
        }
        let _ = fs::remove_file(process_path(self.repo, &self.sha));
    }
}

pub fn run_fix(repo: &GitRepo, paths: &MqPaths, opts: &FixOptions) -> Result<FixReport> {
    let (cfg, _, _, target_branch) = load_trusted_target_config(repo, opts.local_only)?;
    if cfg.fixer.command.trim().is_empty() {
        return Ok(FixReport {
            status: "disabled".into(),
            item_id: opts.item_id.clone(),
            attempt: 0,
            worktree: None,
            pid: None,
            prompt: None,
            next_action: "Set `[fixer] command = \"...\"` in .mq.toml to enable `git mq fix`.".into(),
        });
    }

    let fixers_dir = paths.root.join("fixers");
    fs::create_dir_all(&fixers_dir)?;
    let dispatch = fs::File::create(fixers_dir.join("dispatch.lock"))?;
    fs2::FileExt::lock_exclusive(&dispatch)?;
    let active = prune_and_count_active(&fixers_dir);
    if cfg.fixer.max_concurrent > 0 && active >= cfg.fixer.max_concurrent {
        return Ok(FixReport {
            status: "at_capacity".into(),
            item_id: opts.item_id.clone(),
            attempt: 0,
            worktree: None,
            pid: None,
            prompt: None,
            next_action: format!(
                "{active}/{} fixer(s) already running; skipping dispatch.",
                cfg.fixer.max_concurrent
            ),
        });
    }

    if !opts.force {
        if let Some(ref id) = opts.item_id {
            if let Some(pid) = active_watcher_pid(&paths.root, id) {
                return Ok(FixReport {
                    status: "watched".into(),
                    item_id: Some(id.clone()),
                    attempt: 0,
                    worktree: None,
                    pid: Some(pid),
                    prompt: None,
                    next_action: format!(
                        "Active watcher (pid {pid}) is already handling '{id}'; skipping fixer dispatch."
                    ),
                });
            }
        }
    }

    if opts.dry_run {
        let failures = load_failures(paths)?;
        let card = match opts.item_id.as_deref() {
            Some(id) => failures.into_iter().find(|f| f.item_id == id),
            None => failures.into_iter().next(),
        };
        let Some(card) = card else {
            return Ok(FixReport {
                status: "empty".into(),
                item_id: opts.item_id.clone(),
                attempt: 0,
                worktree: None,
                pid: None,
                prompt: None,
                next_action: "No matching failure card available.".into(),
            });
        };
        let attempts_path = paths.root.join("fix-attempts.json");
        let attempt = peek_attempt(&attempts_path, &card.item_id, cfg.fixer.max_attempts).unwrap_or(cfg.fixer.max_attempts);
        let failure_json = card.to_bounded_json();
        let prompt = build_fixer_prompt(&card.item_id, &target_branch, Path::new("<isolated-worktree>"), &failure_json);
        return Ok(FixReport {
            status: "dry_run".into(),
            item_id: Some(card.item_id),
            attempt,
            worktree: card.worktree_path,
            pid: None,
            prompt: Some(prompt),
            next_action: "Dry run only; no claim or agent spawned.".into(),
        });
    }

    // Serialize selection and attempt accounting (including --next). The live
    // CAS claim excludes a second dispatch after this short lock is dropped.
    let attempts_path = paths.root.join("fix-attempts.json");
    let mut exhausted = None;
    let mut selected = None;
    for card in load_failures(paths)? {
        let id = &card.item_id;
        if opts.item_id.as_ref().is_some_and(|q| {
            !crate::engine::wt::matches_card_or_lease(id, card.lease_id.as_deref(), q)
        }) {
            continue;
        }
        if !opts.force
            && (active_watcher_pid(&paths.root, id).is_some()
                || std::env::var("MQ_WATCHED_ITEM").as_ref() == Ok(id))
        {
            continue;
        }
        if opts.item_id.is_none() && card.owner.as_deref().is_some_and(|o| o != "git-mq-fix") {
            continue;
        }
        if peek_attempt(&attempts_path, id, cfg.fixer.max_attempts).is_none() {
            exhausted = Some(id.clone());
            continue;
        }
        let claim = claim_failure(
            repo,
            paths,
            Some(id),
            "git-mq-fix",
            None,
            cfg.fixer.ttl_secs,
            opts.local_only,
        )?;
        if claim.status == "claimed" || opts.item_id.is_some() {
            selected = Some(claim);
            break;
        }
    }
    let Some(claim) = selected else {
        let status = if exhausted.is_some() {
            "max_attempts_reached"
        } else {
            "none_available"
        };
        return Ok(FixReport {
            status: status.into(),
            attempt: if exhausted.is_some() {
                cfg.fixer.max_attempts
            } else {
                0
            },
            item_id: exhausted,
            worktree: None,
            pid: None,
            prompt: None,
            next_action: "No eligible failures remain for automatic dispatch.".into(),
        });
    };
    if claim.status != "claimed" {
        return Ok(FixReport {
            status: claim.status,
            item_id: opts.item_id.clone(),
            attempt: 0,
            worktree: None,
            pid: None,
            prompt: None,
            next_action: claim.next_action,
        });
    }
    let lease = claim.lease.context("missing fixer claim")?;
    let item_id = lease.item_id;
    let mut guard = FixClaim {
        repo,
        item_id: item_id.clone(),
        name: format!("{}{}", cfg.queue.normalized_claimed_prefix(), item_id),
        sha: lease.lease_sha,
        remote: super::drain::effective_queue_remote(repo, &cfg, opts.local_only),
    };
    guard.track(std::process::id())?;
    let attempt = next_attempt(&attempts_path, &item_id, cfg.fixer.max_attempts)
        .context("failed to reserve fixer attempt")?;
    drop(dispatch);
    metrics::record(
        &metrics::repo_metrics_path(&paths.root),
        &MetricsEvent::Claim {
            ts: metrics::now_unix(),
            repo: repo.repo_name(),
        },
    );
    let worktree = resolve_fixer_worktree(
        repo,
        paths,
        &item_id,
        claim.worktree_path.as_deref(),
        cfg.fixer.ttl_secs,
    )?;
    let failure_json = claim
        .failure
        .as_ref()
        .map(FailureReport::to_bounded_json)
        .unwrap_or_else(|| "{}".into());
    let prompt = build_fixer_prompt(&item_id, &target_branch, &worktree, &failure_json);

    let rep = spawn_fixer(
        &cfg.fixer.command,
        &worktree,
        &fixers_dir,
        &item_id,
        &failure_json,
        &prompt,
        attempt,
        opts.background,
        &guard,
    )?;
    if opts.background {
        guard.track(rep.pid.context("missing background fixer PID")?)?;
        guard.sha.clear();
    }
    metrics::record(
        &metrics::repo_metrics_path(&paths.root),
        &MetricsEvent::Fix {
            ts: metrics::now_unix(),
            repo: repo.repo_name(),
            status: rep.status.clone(),
        },
    );
    Ok(rep)
}

fn resolve_fixer_worktree(
    repo: &GitRepo,
    paths: &MqPaths,
    item_id: &str,
    existing: Option<&str>,
    ttl_secs: u64,
) -> Result<PathBuf> {
    if let Some(p) = existing {
        let pb = PathBuf::from(p);
        if pb.exists() {
            return Ok(pb);
        }
    }
    let slug: String = item_id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c.to_ascii_lowercase() } else { '-' })
        .take(28)
        .collect();
    let wt_name = format!("fix-{}", slug.trim_matches('-'));
    let rep = wt_new(
        repo,
        paths,
        &WtNewOptions {
            kind: crate::engine::brake::WorkKind::Repair,
            name: wt_name,
            from: Vec::new(),
            after: Vec::new(),
            locks: vec![format!("fix:{item_id}")],
            path: None,
            owner: Some("git-mq-fix".into()),
            session: None,
            ttl: Some(ttl_secs),
            pid: None,
            meta: Default::default(),
        },
    )?;
    Ok(PathBuf::from(rep.lease.path))
}

fn build_fixer_command(
    command: &str,
    worktree: &Path,
    item_id: &str,
    failure_json: &str,
) -> Command {
    let mut cmd = shell_command(command);
    cmd.current_dir(worktree)
        .env("MQ_ITEM_ID", item_id)
        .env("MQ_FAILURE_JSON", failure_json)
        .env("MQ_WORKTREE_PATH", worktree)
        .stdin(Stdio::piped());
    cmd
}

/// Internal wrapper entrypoint executed by `git mq fix --background` to record exit metrics.
pub fn run_detached_fixer(
    repo: &GitRepo,
    paths: &MqPaths,
    item_id: &str,
    worktree: &Path,
    prompt_file: &Path,
    command: &str,
) -> Result<i32> {
    let fixers_dir = paths.root.join("fixers");
    let (cfg, _, _, _) = load_trusted_target_config(repo, false)?;
    let _guard = FixClaim {
        repo,
        item_id: item_id.to_string(),
        name: format!("{}{}", cfg.queue.normalized_claimed_prefix(), item_id),
        sha: std::env::var("MQ_FIX_CLAIM_SHA")
            .ok()
            .filter(|sha| {
                (matches!(sha.len(), 40 | 64) && sha.bytes().all(|c| c.is_ascii_hexdigit()))
                    || sha
                        .strip_prefix("ledger-seq-")
                        .is_some_and(|n| !n.is_empty() && n.bytes().all(|c| c.is_ascii_digit()))
            })
            .unwrap_or_default(),
        remote: std::env::var("MQ_FIX_CLAIM_REMOTE")
            .ok()
            .filter(|s| !s.is_empty()),
    };
    let pid_file = fixers_dir.join(format!("{item_id}.pid"));
    let failure_file = fixers_dir.join(format!("{item_id}.failure.json"));
    let prompt = fs::read_to_string(prompt_file).unwrap_or_default();
    let failure_json = fs::read_to_string(&failure_file).unwrap_or_else(|_| "{}".into());

    let mut cmd = build_fixer_command(command, worktree, item_id, &failure_json);
    let mut child = cmd
        .spawn()
        .with_context(|| format!("spawn detached fixer `{command}`"))?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(prompt.as_bytes());
    }
    let status = child.wait()?;
    let _ = fs::remove_file(&pid_file);
    let _ = fs::remove_file(prompt_file);
    let _ = fs::remove_file(&failure_file);

    metrics::record(
        &metrics::repo_metrics_path(&paths.root),
        &MetricsEvent::Fix {
            ts: metrics::now_unix(),
            repo: repo.repo_name(),
            status: if status.success() {
                "detached_completed".into()
            } else {
                "detached_failed".into()
            },
        },
    );
    Ok(status.code().unwrap_or(1))
}

#[allow(clippy::too_many_arguments)]
fn spawn_fixer(
    command: &str,
    worktree: &Path,
    fixers_dir: &Path,
    item_id: &str,
    failure_json: &str,
    prompt: &str,
    attempt: u32,
    background: bool,
    claim: &FixClaim,
) -> Result<FixReport> {
    if background {
        let prompt_file = fixers_dir.join(format!("{item_id}.prompt"));
        let failure_file = fixers_dir.join(format!("{item_id}.failure.json"));
        write_file_ensuring_dir(&prompt_file, prompt.as_bytes())?;
        write_file_ensuring_dir(&failure_file, failure_json.as_bytes())?;

        let log_file = fixers_dir.join(format!("{item_id}.log"));
        let log = fs::OpenOptions::new().create(true).append(true).open(&log_file)?;
        let log_err = log.try_clone()?;

        let exe = std::env::current_exe().context("resolve git-mq executable for detached fixer")?;
        let mut cmd = Command::new(exe);
        cmd.current_dir(worktree)
            .env("MQ_FIX_CLAIM_SHA", &claim.sha)
            .env(
                "MQ_FIX_CLAIM_REMOTE",
                claim.remote.as_deref().unwrap_or_default(),
            )
            .args(["fix", "--internal-run", "--item", item_id, "--worktree"])
            .arg(worktree)
            .arg("--prompt-file")
            .arg(&prompt_file)
            .args(["--command", command])
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(log_err));
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        let child = cmd
            .spawn()
            .with_context(|| format!("spawn detached fixer wrapper for `{command}`"))?;
        let pid = child.id();
        let _ = write_file_ensuring_dir(&fixers_dir.join(format!("{item_id}.pid")), pid.to_string().as_bytes());
        return Ok(FixReport {
            status: "spawned".into(),
            item_id: Some(item_id.into()),
            attempt,
            worktree: Some(worktree.display().to_string()),
            pid: Some(pid),
            prompt: None,
            next_action: format!("Fixer spawned (pid {pid}); log at {}", log_file.display()),
        });
    }

    let mut cmd = build_fixer_command(command, worktree, item_id, failure_json);
    let mut child = cmd.spawn().with_context(|| format!("spawn fixer `{command}`"))?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(prompt.as_bytes());
    }
    let pid = child.id();
    let pid_file = fixers_dir.join(format!("{item_id}.pid"));
    let _ = write_file_ensuring_dir(&pid_file, pid.to_string().as_bytes());
    let status = child.wait()?;
    let _ = fs::remove_file(&pid_file);

    Ok(FixReport {
        status: if status.success() { "completed".into() } else { "failed".into() },
        item_id: Some(item_id.into()),
        attempt,
        worktree: Some(worktree.display().to_string()),
        pid: Some(pid),
        prompt: None,
        next_action: format!("Fixer exited with {status}"),
    })
}

pub fn build_fixer_prompt(item_id: &str, target_branch: &str, worktree: &Path, failure_json: &str) -> String {
    format!(
        "You are fixing a quarantined git-mq item `{item_id}` in isolated worktree `{}` (target branch `{target_branch}`).\n\
        Failure card (<=2 KB JSON):\n\
        {failure_json}\n\n\
        You MUST take exactly one of these 3 exits:\n\
        1. Fix & resubmit: run `retry_command` (or resolve the conflict/error), commit cleanly, and run `git mq submit --replaces {item_id}`.\n\
        2. Discard if obsolete: if already fixed or superseded on `{target_branch}`, run `git mq discard {item_id}`.\n\
        3. Escalate if blocked: explain what blocks it and exit non-zero (never force-push or bypass gates).\n",
        worktree.display()
    )
}

fn peek_attempt(path: &Path, item_id: &str, max_attempts: u32) -> Option<u32> {
    let map: BTreeMap<String, u32> = fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default();
    let count = map.get(item_id).copied().unwrap_or(0);
    if max_attempts > 0 && count >= max_attempts {
        None
    } else {
        Some(count + 1)
    }
}

fn next_attempt(path: &Path, item_id: &str, max_attempts: u32) -> Option<u32> {
    let mut map: BTreeMap<String, u32> = fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default();
    let count = map.get(item_id).copied().unwrap_or(0);
    if max_attempts > 0 && count >= max_attempts {
        return None;
    }
    let next = count + 1;
    map.insert(item_id.to_string(), next);
    crate::engine::lock::write_atomic(path, &serde_json::to_vec_pretty(&map).ok()?).ok()?;
    Some(next)
}

fn prune_and_count_active(fixers_dir: &Path) -> usize {
    let Ok(entries) = fs::read_dir(fixers_dir) else {
        return 0;
    };
    let mut alive = 0usize;
    for entry in entries.flatten() {
        let p = entry.path();
        if p.extension().and_then(|e| e.to_str()) != Some("pid") {
            continue;
        }
        let pid_opt = fs::read_to_string(&p)
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok());
        if pid_opt.is_some_and(is_pid_alive) {
            alive += 1;
        } else {
            let _ = fs::remove_file(&p);
        }
    }
    alive
}

pub fn watcher_pid_path(mq_root: &Path, item_id: &str) -> PathBuf {
    mq_root.join("watchers").join(format!("{item_id}.pid"))
}

pub fn write_watcher_pid(mq_root: &Path, item_id: &str, pid: u32) {
    let pid_path = watcher_pid_path(mq_root, item_id);
    let _ = write_file_ensuring_dir(&pid_path, pid.to_string().as_bytes());
}

/// RAII guard that keeps `.git/mq/watchers/<id>.pid` alive while waiting on an item.
pub struct WatchGuard {
    pid_path: PathBuf,
}

impl WatchGuard {
    pub fn acquire(mq_root: &Path, id: &str) -> Self {
        write_watcher_pid(mq_root, id, std::process::id());
        Self {
            pid_path: watcher_pid_path(mq_root, id),
        }
    }

    pub fn adopt(mq_root: &Path, id: &str) -> Self {
        Self {
            pid_path: watcher_pid_path(mq_root, id),
        }
    }
}

impl Drop for WatchGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.pid_path);
    }
}

pub fn active_watcher_pid(mq_root: &Path, item_id: &str) -> Option<u32> {
    let pid_path = watcher_pid_path(mq_root, item_id);
    let pid = fs::read_to_string(&pid_path)
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok());
    if let Some(p) = pid.filter(|&p| is_pid_alive(p)) {
        return Some(p);
    }
    let _ = fs::remove_file(&pid_path);
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn prompt_contains_three_way_exit_and_card() {
        let p = build_fixer_prompt("api-123", "main", Path::new("/tmp/wt"), r#"{"gate":"test"}"#);
        assert!(p.contains("git mq submit --replaces api-123"));
        assert!(p.contains("git mq discard api-123"));
        assert!(p.contains("Escalate if blocked"));
        assert!(p.contains(r#"{"gate":"test"}"#));
    }

    #[test]
    fn attempt_guard_stops_at_max_attempts() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fix-attempts.json");
        assert_eq!(next_attempt(&path, "item-1", 2), Some(1));
        assert_eq!(next_attempt(&path, "item-1", 2), Some(2));
        assert_eq!(next_attempt(&path, "item-1", 2), None);
        // Independent item still gets its own budget.
        assert_eq!(next_attempt(&path, "item-2", 2), Some(1));
    }

    #[test]
    fn prune_removes_dead_pid_files_and_counts_self() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("dead.pid"), "999999").unwrap();
        fs::write(dir.path().join("alive.pid"), std::process::id().to_string()).unwrap();
        assert_eq!(prune_and_count_active(dir.path()), 1);
        assert!(!dir.path().join("dead.pid").exists());
    }

    #[test]
    fn active_watcher_pid_detects_live_and_prunes_dead() {
        let dir = TempDir::new().unwrap();
        let watchers = dir.path().join("watchers");
        fs::create_dir_all(&watchers).unwrap();
        fs::write(watchers.join("dead-1.pid"), "999999").unwrap();
        fs::write(watchers.join("live-1.pid"), std::process::id().to_string()).unwrap();

        assert_eq!(active_watcher_pid(dir.path(), "dead-1"), None);
        assert!(!watchers.join("dead-1.pid").exists());
        assert_eq!(active_watcher_pid(dir.path(), "live-1"), Some(std::process::id()));
    }
}
