use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;

use crate::engine::config::{ExecutorConfig, ExecutorKind};
use crate::engine::proc::{run_isolated, run_json_plugin, shell_command};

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

/// Canonical gate request shared by `LocalShellExecutor` and `[executor] kind = "cmd"` plugins.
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_blob_dir: Option<String>,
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

/// Canonical gate response returned by any `GateExecutor`.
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
    fn execute(&self, req: &ExecutorRequestV1) -> Result<ExecutorResponseV1>;
}

/// Default local process-group isolated shell executor.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalShellExecutor;

impl GateExecutor for LocalShellExecutor {
    fn name(&self) -> &'static str {
        "local"
    }

    fn execute(&self, req: &ExecutorRequestV1) -> Result<ExecutorResponseV1> {
        let mut command = shell_command(&req.cmd);
        command
            .current_dir(&req.worktree)
            .env(&req.summary_env_key, &req.summary_path)
            .env("MQ_WORKERS", req.workers.to_string())
            .env("MQ_BATCH_ID", req.batch_number.to_string())
            .env("MQ_VERIFY_MODE", &req.verify_mode);
        if let Some(ref base_sha) = req.base_sha {
            command.env("MQ_BASE_SHA", base_sha);
        } else {
            command.env_remove("MQ_BASE_SHA");
        }
        if let Some(ref head_sha) = req.candidate_sha {
            command.env("MQ_HEAD_SHA", head_sha);
        } else {
            command.env_remove("MQ_HEAD_SHA");
        }
        if let Some(ref snapshot_dir) = req.snapshot_dir {
            let _ = std::fs::create_dir_all(snapshot_dir);
            command.env("MQ_SNAPSHOT_DIR", snapshot_dir);
        } else {
            command.env_remove("MQ_SNAPSHOT_DIR");
        }
        if let Some(ref local_blob_dir) = req.local_blob_dir {
            let _ = std::fs::create_dir_all(local_blob_dir);
            command.env("MQ_LOCAL_BLOB_DIR", local_blob_dir);
            if let Some(ref base_sha) = req.base_sha {
                let base_blob_dir = Path::new(local_blob_dir).join(base_sha);
                let _ = std::fs::create_dir_all(&base_blob_dir);
                command.env("MQ_BASE_LOCAL_BLOB_DIR", &base_blob_dir);
            } else {
                command.env_remove("MQ_BASE_LOCAL_BLOB_DIR");
            }
            if let Some(ref head_sha) = req.candidate_sha {
                let head_blob_dir = Path::new(local_blob_dir).join(head_sha);
                let _ = std::fs::create_dir_all(&head_blob_dir);
                command.env("MQ_HEAD_LOCAL_BLOB_DIR", &head_blob_dir);
            } else {
                command.env_remove("MQ_HEAD_LOCAL_BLOB_DIR");
            }
        } else {
            command.env_remove("MQ_LOCAL_BLOB_DIR");
            command.env_remove("MQ_BASE_LOCAL_BLOB_DIR");
            command.env_remove("MQ_HEAD_LOCAL_BLOB_DIR");
        }
        if let Some(ref targets_file) = req.targets_file {
            command.env("MQ_VERIFY_TARGETS_FILE", targets_file);
        } else {
            command.env_remove("MQ_VERIFY_TARGETS_FILE");
        }

        let out = run_isolated(
            &mut command,
            Path::new(&req.summary_path),
            None,
            req.timeout_secs.max(1),
            true,
        )?;
        Ok(ExecutorResponseV1 {
            schema_version: 1,
            exit_code: out.exit_code,
            timed_out: out.timed_out,
            output: String::from_utf8_lossy(&out.stdout).into_owned(),
            summary_json: None,
            attestation: Some(ExecAttestation {
                executor: "local".into(),
                vm_id: None,
                base_sha: req.base_sha.clone(),
                candidate_sha: req.candidate_sha.clone(),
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

impl CommandExecutor {
    pub fn new(cmd: impl Into<String>) -> Self {
        Self { cmd: cmd.into() }
    }
}

impl GateExecutor for CommandExecutor {
    fn name(&self) -> &'static str {
        "cmd"
    }

    fn execute(&self, req: &ExecutorRequestV1) -> Result<ExecutorResponseV1> {
        if req.schema_version != 1 {
            bail!(
                "unsupported ExecutorRequestV1 schema_version {} (expected 1)",
                req.schema_version
            );
        }
        let outer_timeout = req.timeout_secs.max(1).saturating_add(30);
        let mut resp: ExecutorResponseV1 = run_json_plugin(
            &self.cmd,
            Path::new(&req.worktree),
            Path::new(&req.summary_path),
            outer_timeout,
            req,
        )?;

        if resp.schema_version != 1 {
            bail!(
                "unsupported ExecutorResponseV1 schema_version {} (expected 1)",
                resp.schema_version
            );
        }
        validate_attestation(&self.cmd, req, resp.attestation.as_ref())?;
        if resp.attestation.is_none() {
            resp.attestation = Some(ExecAttestation {
                executor: "cmd".into(),
                vm_id: None,
                base_sha: req.base_sha.clone(),
                candidate_sha: req.candidate_sha.clone(),
                trust_tier: req.trust_tier,
                ac_write_blocked: false,
            });
        }
        Ok(resp)
    }
}

fn validate_attestation(
    cmd: &str,
    req: &ExecutorRequestV1,
    attestation: Option<&ExecAttestation>,
) -> Result<()> {
    let Some(att) = attestation else {
        return Ok(());
    };
    if let (Some(req_base), Some(att_base)) = (req.base_sha.as_deref(), att.base_sha.as_deref()) {
        if req_base != att_base {
            bail!(
                "executor '{cmd}' attested base_sha '{att_base}' != requested '{req_base}'"
            );
        }
    }
    if let (Some(req_cand), Some(att_cand)) = (
        req.candidate_sha.as_deref(),
        att.candidate_sha.as_deref(),
    ) {
        if req_cand != att_cand {
            bail!(
                "executor '{cmd}' attested candidate_sha '{att_cand}' != requested '{req_cand}'"
            );
        }
    }
    if att.trust_tier != req.trust_tier {
        bail!(
            "executor '{cmd}' attested trust_tier {:?} != requested {:?}",
            att.trust_tier,
            req.trust_tier
        );
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_req(dir: &Path, summary_path: &Path) -> ExecutorRequestV1 {
        ExecutorRequestV1 {
            schema_version: 1,
            gate_name: "verify".into(),
            cmd: "echo hi".into(),
            worktree: dir.display().to_string(),
            base_sha: Some("base1".into()),
            candidate_sha: Some("cand2".into()),
            snapshot_dir: None,
            local_blob_dir: None,
            timeout_secs: 5,
            summary_env_key: "MQ_SUMMARY_JSON".into(),
            summary_path: summary_path.display().to_string(),
            workers: 1,
            batch_number: 1,
            verify_mode: "full".into(),
            targets_file: None,
            verify_targets: Vec::new(),
            changed_paths: Vec::new(),
            trust_tier: TrustTier::Speculative,
        }
    }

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
        let mut req = sample_req(dir.path(), &summary_path);
        req.verify_mode = "scoped".into();
        req.verify_targets = vec!["//a:t".into()];
        let out = exec.execute(&req).unwrap();

        assert_eq!(out.exit_code, Some(0));
        assert!(!out.timed_out);
        assert_eq!(out.output, "ok from cmd");
        assert_eq!(
            out.summary_json.as_deref(),
            Some(r#"{"passed_targets":["//a:t"]}"#)
        );
        let att = out.attestation.unwrap();
        assert_eq!(att.executor, "custom-cmd");
        assert!(att.ac_write_blocked);

        let bad_exec = CommandExecutor::new("echo 'boom' >&2; exit 2");
        let err = bad_exec.execute(&sample_req(dir.path(), &summary_path)).unwrap_err();
        assert!(err.to_string().contains("boom"), "{err:#}");

        let bad_schema = CommandExecutor::new(
            r#"printf '{"schema_version":2,"exit_code":0,"timed_out":false,"output":""}'"#,
        );
        assert!(bad_schema
            .execute(&sample_req(dir.path(), &summary_path))
            .unwrap_err()
            .to_string()
            .contains("schema_version 2"));

        let bad_cand = CommandExecutor::new(
            r#"printf '{"schema_version":1,"exit_code":0,"timed_out":false,"output":"","attestation":{"executor":"x","base_sha":"base1","candidate_sha":"wrong","trust_tier":"speculative","ac_write_blocked":false}}'"#,
        );
        assert!(bad_cand
            .execute(&sample_req(dir.path(), &summary_path))
            .unwrap_err()
            .to_string()
            .contains("candidate_sha"));

        let bad_base = CommandExecutor::new(
            r#"printf '{"schema_version":1,"exit_code":0,"timed_out":false,"output":"","attestation":{"executor":"x","base_sha":"stale","candidate_sha":"cand2","trust_tier":"speculative","ac_write_blocked":false}}'"#,
        );
        assert!(bad_base
            .execute(&sample_req(dir.path(), &summary_path))
            .unwrap_err()
            .to_string()
            .contains("base_sha"));

        let bad_tier = CommandExecutor::new(
            r#"printf '{"schema_version":1,"exit_code":0,"timed_out":false,"output":"","attestation":{"executor":"x","base_sha":"base1","candidate_sha":"cand2","trust_tier":"trusted_main","ac_write_blocked":false}}'"#,
        );
        assert!(bad_tier
            .execute(&sample_req(dir.path(), &summary_path))
            .unwrap_err()
            .to_string()
            .contains("trust_tier"));

        let timed_out_zero = CommandExecutor::new(
            r#"printf '{"schema_version":1,"exit_code":0,"timed_out":true,"output":"partial"}'"#,
        );
        let to_out = timed_out_zero
            .execute(&sample_req(dir.path(), &summary_path))
            .unwrap();
        assert!(to_out.timed_out);
        assert!(!summary_path.with_extension("proc.out").exists());
    }

    #[cfg(unix)]
    #[test]
    fn local_executor_exposes_snapshot_local_blob_and_sha_env_vars() {
        let dir = tempfile::tempdir().unwrap();
        let summary_path = dir.path().join("summary.json");
        let snap_dir = dir.path().join("nested/mq/snapshots");
        let local_blob_dir = dir.path().join("nested/mq/local-blob");
        assert!(!snap_dir.exists());
        assert!(!local_blob_dir.exists());

        let mut req = sample_req(dir.path(), &summary_path);
        req.cmd = "printf '%s|%s|%s|%s|%s|%s' \"$MQ_BASE_SHA\" \"$MQ_HEAD_SHA\" \"$MQ_SNAPSHOT_DIR\" \"$MQ_LOCAL_BLOB_DIR\" \"$MQ_BASE_LOCAL_BLOB_DIR\" \"$MQ_HEAD_LOCAL_BLOB_DIR\"".into();
        req.base_sha = Some("aaaa1111".into());
        req.candidate_sha = Some("bbbb2222".into());
        req.snapshot_dir = Some(snap_dir.display().to_string());
        req.local_blob_dir = Some(local_blob_dir.display().to_string());

        let out = LocalShellExecutor.execute(&req).unwrap();
        assert_eq!(out.exit_code, Some(0));
        assert!(snap_dir.is_dir(), "expected MQ_SNAPSHOT_DIR to be created automatically");
        assert!(local_blob_dir.is_dir(), "expected MQ_LOCAL_BLOB_DIR to be created automatically");
        assert!(local_blob_dir.join("aaaa1111").is_dir(), "expected MQ_BASE_LOCAL_BLOB_DIR to be created");
        assert!(local_blob_dir.join("bbbb2222").is_dir(), "expected MQ_HEAD_LOCAL_BLOB_DIR to be created");
        assert_eq!(
            out.output,
            format!(
                "aaaa1111|bbbb2222|{}|{}|{}|{}",
                snap_dir.display(),
                local_blob_dir.display(),
                local_blob_dir.join("aaaa1111").display(),
                local_blob_dir.join("bbbb2222").display()
            )
        );

        // When omitted, env vars should not leak from parent environment.
        let mut req_none = sample_req(dir.path(), &summary_path);
        req_none.cmd = "printf '%s|%s|%s|%s|%s|%s' \"${MQ_BASE_SHA:-unset}\" \"${MQ_HEAD_SHA:-unset}\" \"${MQ_SNAPSHOT_DIR:-unset}\" \"${MQ_LOCAL_BLOB_DIR:-unset}\" \"${MQ_BASE_LOCAL_BLOB_DIR:-unset}\" \"${MQ_HEAD_LOCAL_BLOB_DIR:-unset}\"".into();
        req_none.base_sha = None;
        req_none.candidate_sha = None;
        req_none.snapshot_dir = None;
        req_none.local_blob_dir = None;

        let out_none = LocalShellExecutor.execute(&req_none).unwrap();
        assert_eq!(out_none.exit_code, Some(0));
        assert_eq!(out_none.output, "unset|unset|unset|unset|unset|unset");
    }
}
