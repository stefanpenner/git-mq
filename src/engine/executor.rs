use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::engine::config::{ExecutorConfig, ExecutorKind};
use crate::engine::firecracker::FirecrackerVsockExecutor;

/// Trust tier assigned by the coordinator to an execution sandbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrustTier {
    /// Unlanded candidate batch / PR verification: read-only shared main AC.
    #[default]
    Speculative,
    /// Post-land trusted `main` verification: allowed to populate shared AC.
    TrustedMain,
}

/// Auditable execution metadata returned by a `GateExecutor`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecAttestation {
    pub executor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vm_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_sha: Option<String>,
    pub trust_tier: TrustTier,
    pub ac_write_blocked: bool,
}

/// Inputs passed to a `GateExecutor` for one gate attempt.
#[derive(Debug, Clone)]
pub struct GateExecRequest<'a> {
    pub gate_name: &'a str,
    pub cmd: &'a str,
    pub worktree: &'a Path,
    pub base_sha: Option<&'a str>,
    pub candidate_sha: Option<&'a str>,
    pub timeout_secs: u64,
    pub summary_env_key: &'a str,
    pub summary_path: &'a Path,
    pub workers: usize,
    pub batch_number: u64,
    pub verify_mode: &'a str,
    pub targets_file: Option<&'a Path>,
    pub verify_targets: &'a [String],
    pub changed_paths: &'a [String],
    pub trust_tier: TrustTier,
}

/// Output captured from one gate attempt.
#[derive(Debug, Clone)]
pub struct GateExecOutput {
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub output: Vec<u8>,
    pub summary_bytes: Option<Vec<u8>>,
    pub attestation: Option<ExecAttestation>,
}

/// Pluggable gate execution backend (`local` shell vs sandboxed `firecracker_vsock`).
pub trait GateExecutor: Send + Sync {
    fn name(&self) -> &'static str;
    fn execute(&self, req: &GateExecRequest<'_>) -> Result<GateExecOutput>;
}

/// Default local process-group isolated shell executor.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalShellExecutor;

impl GateExecutor for LocalShellExecutor {
    fn name(&self) -> &'static str {
        "local"
    }

    fn execute(&self, req: &GateExecRequest<'_>) -> Result<GateExecOutput> {
        let (exit_code, timed_out, output) = exec_shell_isolated(
            req.cmd,
            req.worktree,
            req.timeout_secs.max(1),
            req.summary_env_key,
            req.summary_path,
            req.workers,
            req.batch_number,
            req.verify_mode,
            req.targets_file,
        )?;
        Ok(GateExecOutput {
            exit_code,
            timed_out,
            output,
            summary_bytes: None,
            attestation: Some(ExecAttestation {
                executor: "local".into(),
                vm_id: None,
                base_sha: req.base_sha.map(ToOwned::to_owned),
                candidate_sha: req.candidate_sha.map(ToOwned::to_owned),
                trust_tier: req.trust_tier,
                ac_write_blocked: false,
            }),
        })
    }
}

/// Construct the configured `GateExecutor`, failing closed if required settings are missing.
pub fn build_executor(cfg: &ExecutorConfig) -> Result<Box<dyn GateExecutor>> {
    match cfg.kind {
        ExecutorKind::Local => Ok(Box::new(LocalShellExecutor)),
        ExecutorKind::FirecrackerVsock => {
            let fc_cfg = cfg.firecracker.clone().unwrap_or_default();
            let has_uds = fc_cfg
                .vsock_uds_path
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
            let has_snapshot =
                !fc_cfg.snapshot_path.trim().is_empty() && !fc_cfg.mem_file_path.trim().is_empty();
            if !has_uds && !has_snapshot {
                bail!(
                    "firecracker_vsock executor requires `[executor.firecracker]` with either `vsock_uds_path` or both `snapshot_path` and `mem_file_path`"
                );
            }
            Ok(Box::new(FirecrackerVsockExecutor::new(fc_cfg)))
        }
    }
}

/// Run a shell command in its own process group so timeout kills the entire child tree cleanly.
#[allow(clippy::too_many_arguments)]
fn exec_shell_isolated(
    cmd: &str,
    worktree: &Path,
    timeout_secs: u64,
    summary_env_key: &str,
    summary_path: &Path,
    workers: usize,
    batch_number: u64,
    verify_mode: &str,
    targets_file: Option<&Path>,
) -> Result<(Option<i32>, bool, Vec<u8>)> {
    let capture_path = summary_path.with_extension("out");
    let out_file = File::create(&capture_path)?;
    let err_file = out_file.try_clone()?;

    let mut command = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.args(["/C", cmd]);
        c
    } else {
        let mut c = Command::new("sh");
        c.args(["-c", cmd]);
        c
    };

    command
        .current_dir(worktree)
        .env(summary_env_key, summary_path)
        .env("MQ_WORKERS", workers.to_string())
        .env("MQ_BATCH_ID", batch_number.to_string())
        .env("MQ_VERIFY_MODE", verify_mode)
        .stdin(Stdio::null())
        .stdout(Stdio::from(out_file))
        .stderr(Stdio::from(err_file));

    if let Some(path) = targets_file {
        command.env("MQ_VERIFY_TARGETS_FILE", path);
    } else {
        command.env_remove("MQ_VERIFY_TARGETS_FILE");
    }

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            command.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
    }

    let mut child = command.spawn().with_context(|| format!("failed to spawn gate: {cmd}"))?;
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    let mut timed_out = false;
    let mut exit_code = None;

    loop {
        if let Some(status) = child.try_wait()? {
            exit_code = status.code();
            break;
        }
        if Instant::now() >= deadline {
            timed_out = true;
            kill_process_group(&mut child);
            let _ = child.wait();
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }

    let bytes = fs::read(&capture_path).unwrap_or_default();
    let _ = fs::remove_file(&capture_path);
    Ok((exit_code, timed_out, bytes))
}

#[cfg(unix)]
fn kill_process_group(child: &mut std::process::Child) {
    let pgid = child.id() as libc::pid_t;
    unsafe {
        libc::kill(-pgid, libc::SIGTERM);
    }
    std::thread::sleep(Duration::from_millis(150));
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
    }
}

#[cfg(not(unix))]
fn kill_process_group(child: &mut std::process::Child) {
    let _ = child.kill();
}
