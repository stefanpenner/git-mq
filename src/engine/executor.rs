use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::engine::config::{ExecutorConfig, ExecutorKind};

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

/// Wire request written as JSON to an external `[executor] kind = "cmd"` subprocess on stdin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutorRequestV1 {
    pub schema_version: u32,
    pub gate_name: String,
    pub cmd: String,
    pub worktree: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_sha: Option<String>,
    pub timeout_secs: u64,
    pub summary_env_key: String,
    pub summary_path: String,
    pub workers: usize,
    pub batch_number: u64,
    pub verify_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub targets_file: Option<String>,
    #[serde(default)]
    pub verify_targets: Vec<String>,
    #[serde(default)]
    pub changed_paths: Vec<String>,
    pub trust_tier: TrustTier,
}

impl ExecutorRequestV1 {
    pub fn from_gate_request(req: &GateExecRequest<'_>) -> Self {
        Self {
            schema_version: 1,
            gate_name: req.gate_name.to_string(),
            cmd: req.cmd.to_string(),
            worktree: req.worktree.display().to_string(),
            base_sha: req.base_sha.map(ToOwned::to_owned),
            candidate_sha: req.candidate_sha.map(ToOwned::to_owned),
            timeout_secs: req.timeout_secs.max(1),
            summary_env_key: req.summary_env_key.to_string(),
            summary_path: req.summary_path.display().to_string(),
            workers: req.workers,
            batch_number: req.batch_number,
            verify_mode: req.verify_mode.to_string(),
            targets_file: req.targets_file.map(|p| p.display().to_string()),
            verify_targets: req.verify_targets.to_vec(),
            changed_paths: req.changed_paths.to_vec(),
            trust_tier: req.trust_tier,
        }
    }
}

/// Wire response read as JSON from an external `[executor] kind = "cmd"` subprocess on stdout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutorResponseV1 {
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub timed_out: bool,
    #[serde(default)]
    pub output: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attestation: Option<ExecAttestation>,
}

/// Pluggable gate execution backend (`local` shell vs external `cmd` protocol v1).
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

/// External stdin/stdout JSON v1 executor (`[executor] kind = "cmd"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandExecutor {
    cmd: String,
}

const MAX_EXECUTOR_RESPONSE_BYTES: u64 = 64 * 1024 * 1024;

struct TempFileGuard(std::path::PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn read_bounded(path: &Path, max_bytes: u64, label: &str) -> Result<Vec<u8>> {
    let meta = fs::metadata(path)?;
    if meta.len() > max_bytes {
        bail!(
            "{label} exceeded {} byte limit (got {} bytes)",
            max_bytes,
            meta.len()
        );
    }
    Ok(fs::read(path)?)
}

impl CommandExecutor {
    pub fn new(cmd: impl Into<String>) -> Self {
        Self { cmd: cmd.into() }
    }
}

impl GateExecutor for CommandExecutor {
    fn name(&self) -> &'static str {
        "cmd"
    }

    fn execute(&self, req: &GateExecRequest<'_>) -> Result<GateExecOutput> {
        let payload = serde_json::to_vec(&ExecutorRequestV1::from_gate_request(req))?;
        let out_path = req.summary_path.with_extension("exec.out");
        let err_path = req.summary_path.with_extension("exec.err");
        let _out_guard = TempFileGuard(out_path.clone());
        let _err_guard = TempFileGuard(err_path.clone());
        let out_file = File::create(&out_path)?;
        let err_file = File::create(&err_path)?;

        let mut command = if cfg!(windows) {
            let mut c = Command::new("cmd");
            c.args(["/C", &self.cmd]);
            c
        } else {
            let mut c = Command::new("sh");
            c.args(["-c", &self.cmd]);
            c
        };
        command
            .current_dir(req.worktree)
            .stdin(Stdio::piped())
            .stdout(Stdio::from(out_file))
            .stderr(Stdio::from(err_file));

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

        let mut child = command
            .spawn()
            .with_context(|| format!("failed to spawn external executor '{}'", self.cmd))?;
        if let Some(mut stdin) = child.stdin.take() {
            if let Err(e) = stdin.write_all(&payload) {
                if e.kind() != std::io::ErrorKind::BrokenPipe {
                    return Err(e).context("failed writing ExecutorRequestV1 to executor stdin");
                }
            }
        }

        let outer_timeout = Duration::from_secs(req.timeout_secs.max(1).saturating_add(30));
        let deadline = Instant::now() + outer_timeout;
        let mut outer_timed_out = false;
        let mut status_code = None;
        loop {
            if let Some(status) = child.try_wait()? {
                status_code = status.code();
                break;
            }
            if Instant::now() >= deadline {
                outer_timed_out = true;
                kill_process_group(&mut child);
                let _ = child.wait();
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }

        let stdout_bytes = read_bounded(&out_path, MAX_EXECUTOR_RESPONSE_BYTES, "executor stdout")?;
        let stderr_bytes =
            read_bounded(&err_path, MAX_EXECUTOR_RESPONSE_BYTES, "executor stderr")
                .unwrap_or_default();

        if outer_timed_out {
            let err_s = String::from_utf8_lossy(&stderr_bytes);
            bail!(
                "external executor '{}' timed out after {}s (stderr={})",
                self.cmd,
                outer_timeout.as_secs(),
                err_s.trim()
            );
        }
        if status_code != Some(0) {
            let err_s = String::from_utf8_lossy(&stderr_bytes);
            let out_s = String::from_utf8_lossy(&stdout_bytes);
            bail!(
                "external executor '{}' exited with {:?}: stderr='{}' stdout='{}'",
                self.cmd,
                status_code,
                err_s.trim(),
                out_s.trim()
            );
        }

        let resp: ExecutorResponseV1 = serde_json::from_slice(&stdout_bytes).with_context(|| {
            let out_s = String::from_utf8_lossy(&stdout_bytes);
            let err_s = String::from_utf8_lossy(&stderr_bytes);
            format!(
                "invalid ExecutorResponseV1 JSON from '{}': stdout='{}' stderr='{}'",
                self.cmd,
                out_s.trim(),
                err_s.trim()
            )
        })?;
        if resp.schema_version != 1 {
            bail!(
                "unsupported ExecutorResponseV1 schema_version {} (expected 1)",
                resp.schema_version
            );
        }
        if let Some(ref att) = resp.attestation {
            if let (Some(req_base), Some(att_base)) = (req.base_sha, att.base_sha.as_deref()) {
                if req_base != att_base {
                    bail!(
                        "executor '{}' attested base_sha '{}' != requested '{}'",
                        self.cmd,
                        att_base,
                        req_base
                    );
                }
            }
            if let (Some(req_cand), Some(att_cand)) =
                (req.candidate_sha, att.candidate_sha.as_deref())
            {
                if req_cand != att_cand {
                    bail!(
                        "executor '{}' attested candidate_sha '{}' != requested '{}'",
                        self.cmd,
                        att_cand,
                        req_cand
                    );
                }
            }
            if att.trust_tier != req.trust_tier {
                bail!(
                    "executor '{}' attested trust_tier {:?} != requested {:?}",
                    self.cmd,
                    att.trust_tier,
                    req.trust_tier
                );
            }
        }

        Ok(GateExecOutput {
            exit_code: resp.exit_code,
            timed_out: resp.timed_out,
            output: resp.output.into_bytes(),
            summary_bytes: resp.summary_json.map(String::into_bytes),
            attestation: resp.attestation.or_else(|| {
                Some(ExecAttestation {
                    executor: "cmd".into(),
                    vm_id: None,
                    base_sha: req.base_sha.map(ToOwned::to_owned),
                    candidate_sha: req.candidate_sha.map(ToOwned::to_owned),
                    trust_tier: req.trust_tier,
                    ac_write_blocked: false,
                })
            }),
        })
    }
}

/// Construct the configured `GateExecutor`, failing closed if required settings are missing.
pub fn build_executor(cfg: &ExecutorConfig) -> Result<Box<dyn GateExecutor>> {
    match cfg.kind {
        ExecutorKind::Local => Ok(Box::new(LocalShellExecutor)),
        ExecutorKind::Cmd => {
            let Some(cmd) = cfg
                .cmd
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                bail!("executor `kind = \"cmd\"` requires non-empty `[executor] cmd = \"...\"`");
            };
            Ok(Box::new(CommandExecutor::new(cmd)))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_executor_validates_cmd_config() {
        assert!(build_executor(&ExecutorConfig::default()).is_ok());

        let missing = ExecutorConfig {
            kind: ExecutorKind::Cmd,
            cmd: Some("   ".into()),
        };
        assert!(build_executor(&missing).is_err());

        let valid = ExecutorConfig {
            kind: ExecutorKind::Cmd,
            cmd: Some("cat".into()),
        };
        assert_eq!(build_executor(&valid).unwrap().name(), "cmd");
    }

    #[cfg(unix)]
    #[test]
    fn command_executor_roundtrips_json_and_fails_closed_on_error() {
        let dir = tempfile::tempdir().unwrap();
        let summary_path = dir.path().join("summary.json");
        let exec = CommandExecutor::new(
            r#"python3 -c 'import json,sys; req=json.load(sys.stdin); print(json.dumps({"schema_version":1,"exit_code":0,"timed_out":False,"output":"ok from cmd","summary_json":"{\"passed_targets\":[\"//a:t\"]}","attestation":{"executor":"custom-cmd","base_sha":req["base_sha"],"candidate_sha":req["candidate_sha"],"trust_tier":req["trust_tier"],"ac_write_blocked":True}}))'"#,
        );
        let out = exec
            .execute(&GateExecRequest {
                gate_name: "verify",
                cmd: "echo hi",
                worktree: dir.path(),
                base_sha: Some("base1"),
                candidate_sha: Some("cand2"),
                timeout_secs: 10,
                summary_env_key: "MQ_SUMMARY_JSON",
                summary_path: &summary_path,
                workers: 2,
                batch_number: 7,
                verify_mode: "scoped",
                targets_file: None,
                verify_targets: &["//a:t".to_string()],
                changed_paths: &[],
                trust_tier: TrustTier::Speculative,
            })
            .unwrap();

        assert_eq!(out.exit_code, Some(0));
        assert!(!out.timed_out);
        assert_eq!(out.output, b"ok from cmd");
        assert_eq!(
            out.summary_bytes.as_deref(),
            Some(br#"{"passed_targets":["//a:t"]}"#.as_slice())
        );
        let att = out.attestation.unwrap();
        assert_eq!(att.executor, "custom-cmd");
        assert!(att.ac_write_blocked);

        let bad_exec = CommandExecutor::new("echo 'boom' >&2; exit 2");
        let err = bad_exec
            .execute(&GateExecRequest {
                gate_name: "verify",
                cmd: "echo hi",
                worktree: dir.path(),
                base_sha: None,
                candidate_sha: None,
                timeout_secs: 5,
                summary_env_key: "MQ_SUMMARY_JSON",
                summary_path: &summary_path,
                workers: 1,
                batch_number: 1,
                verify_mode: "full",
                targets_file: None,
                verify_targets: &[],
                changed_paths: &[],
                trust_tier: TrustTier::Speculative,
            })
            .unwrap_err();
        assert!(err.to_string().contains("boom"), "{err:#}");

        // Reject bad schema_version, mismatched candidate_sha / base_sha, and wrong trust_tier.
        let make_req = || GateExecRequest {
            gate_name: "verify",
            cmd: "echo hi",
            worktree: dir.path(),
            base_sha: Some("base1"),
            candidate_sha: Some("cand2"),
            timeout_secs: 5,
            summary_env_key: "MQ_SUMMARY_JSON",
            summary_path: &summary_path,
            workers: 1,
            batch_number: 1,
            verify_mode: "full",
            targets_file: None,
            verify_targets: &[],
            changed_paths: &[],
            trust_tier: TrustTier::Speculative,
        };

        let bad_schema = CommandExecutor::new(
            r#"printf '{"schema_version":2,"exit_code":0,"timed_out":false,"output":""}'"#,
        );
        assert!(bad_schema
            .execute(&make_req())
            .unwrap_err()
            .to_string()
            .contains("schema_version 2"));

        let bad_cand = CommandExecutor::new(
            r#"printf '{"schema_version":1,"exit_code":0,"timed_out":false,"output":"","attestation":{"executor":"x","base_sha":"base1","candidate_sha":"wrong","trust_tier":"speculative","ac_write_blocked":false}}'"#,
        );
        assert!(bad_cand
            .execute(&make_req())
            .unwrap_err()
            .to_string()
            .contains("candidate_sha"));

        let bad_base = CommandExecutor::new(
            r#"printf '{"schema_version":1,"exit_code":0,"timed_out":false,"output":"","attestation":{"executor":"x","base_sha":"stale","candidate_sha":"cand2","trust_tier":"speculative","ac_write_blocked":false}}'"#,
        );
        assert!(bad_base
            .execute(&make_req())
            .unwrap_err()
            .to_string()
            .contains("base_sha"));

        let bad_tier = CommandExecutor::new(
            r#"printf '{"schema_version":1,"exit_code":0,"timed_out":false,"output":"","attestation":{"executor":"x","base_sha":"base1","candidate_sha":"cand2","trust_tier":"trusted_main","ac_write_blocked":false}}'"#,
        );
        assert!(bad_tier
            .execute(&make_req())
            .unwrap_err()
            .to_string()
            .contains("trust_tier"));

        // Timed out responses with exit_code=0 preserve timed_out=true and never clean-leak temp files.
        let timed_out_zero = CommandExecutor::new(
            r#"printf '{"schema_version":1,"exit_code":0,"timed_out":true,"output":"partial"}'"#,
        );
        let to_out = timed_out_zero.execute(&make_req()).unwrap();
        assert!(to_out.timed_out);
        assert!(!summary_path.with_extension("exec.out").exists());
        assert!(!summary_path.with_extension("exec.err").exists());
    }
}
