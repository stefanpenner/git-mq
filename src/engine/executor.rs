use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::atomic::AtomicBool;

use crate::engine::config::{ExecutorConfig, ExecutorKind};
use crate::engine::proc::{run_isolated_with_cancel, run_json_plugin, shell_command};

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

impl TrustTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Speculative => "speculative",
            Self::TrustedMain => "trusted_main",
        }
    }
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

/// Optional submission metadata shared by every item in a verification batch.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateAuthor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_family: Option<crate::core::state::AuthorFamily>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_model: Option<String>,
}

impl GateAuthor {
    pub fn apply_env(&self, command: &mut std::process::Command) {
        for (key, value) in [
            ("MQ_AUTHOR_FAMILY", self.author_family.map(|f| f.as_str())),
            ("MQ_AUTHOR_MODEL", self.author_model.as_deref()),
        ] {
            if let Some(value) = value {
                command.env(key, value);
            } else {
                command.env_remove(key);
            }
        }
    }
}

impl From<&crate::core::state::QueueItem> for GateAuthor {
    fn from(item: &crate::core::state::QueueItem) -> Self {
        Self {
            author_family: item.author_family,
            author_model: item.author_model.clone(),
        }
    }
}

/// Canonical gate request shared by `LocalShellExecutor` and `[executor] kind = "cmd"` plugins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutorRequestV1 {
    #[serde(flatten)]
    pub author: GateAuthor,
    pub schema_version: u32,
    pub gate_name: String,
    pub cmd: String,
    pub worktree: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_sha: Option<String>,
    /// Target-branch-scoped shared analysis-cache base directory (strictly read-only under
    /// `TrustTier::Speculative`; e.g. mounted read-only as `/dev/vdb` in Firecracker microVMs or
    /// passed to Bazel via `--experimental_local_skycache_base_dir`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub analysis_cache_base_dir: Option<String>,
    /// Optional per-candidate writable analysis-cache upper directory (pruned automatically on
    /// land; never created eagerly by `LocalShellExecutor`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub analysis_cache_local_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_blob_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skr1_path: Option<String>,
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
    /// Idiomatic W3C/OTel env vars (`TRACEPARENT`, `TRACESTATE`, `OTEL_EXPORTER_OTLP_*`, `OTEL_RESOURCE_ATTRIBUTES`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub otel_env: Vec<(String, String)>,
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
    fn execute_cancellable(
        &self,
        req: &ExecutorRequestV1,
        _cancel: Option<&AtomicBool>,
    ) -> Result<ExecutorResponseV1> {
        self.execute(req)
    }
}

/// Default local process-group isolated shell executor.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalShellExecutor;

impl GateExecutor for LocalShellExecutor {
    fn name(&self) -> &'static str {
        "local"
    }

    fn execute(&self, req: &ExecutorRequestV1) -> Result<ExecutorResponseV1> {
        self.execute_cancellable(req, None)
    }

    fn execute_cancellable(
        &self,
        req: &ExecutorRequestV1,
        cancel: Option<&AtomicBool>,
    ) -> Result<ExecutorResponseV1> {
        let mut command = shell_command(&req.cmd);
        command
            .current_dir(&req.worktree)
            .env(&req.summary_env_key, &req.summary_path)
            .env("MQ_WORKERS", req.workers.to_string())
            .env("MQ_BATCH_ID", req.batch_number.to_string())
            .env("MQ_VERIFY_MODE", &req.verify_mode)
            .env("MQ_TRUST_TIER", req.trust_tier.as_str());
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
        if let Some(ref base_ac_dir) = req.analysis_cache_base_dir {
            // LocalShellExecutor runs unsandboxed under the host UID (ac_write_blocked = false);
            // skipping mkdir under Speculative avoids mutating read-only mounts/chmod a-w dirs,
            // while Bazel enforces read-only reads via --experimental_local_skycache_base_dir and
            // external sandboxes (`[executor] kind = "cmd"`, e.g. Firecracker ro /dev/vdb) enforce
            // OS-level write blocking (`ac_write_blocked = true`).
            if req.trust_tier == TrustTier::TrustedMain {
                let _ = std::fs::create_dir_all(base_ac_dir);
            }
            command.env("MQ_ANALYSIS_CACHE_BASE_DIR", base_ac_dir);
        } else {
            command.env_remove("MQ_ANALYSIS_CACHE_BASE_DIR");
        }
        if let Some(ref local_ac_dir) = req.analysis_cache_local_dir {
            // Do not create eagerly so pure read-only gates leave no empty directories behind.
            command.env("MQ_ANALYSIS_CACHE_LOCAL_DIR", local_ac_dir);
        } else {
            command.env_remove("MQ_ANALYSIS_CACHE_LOCAL_DIR");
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
        if let Some(ref skr1_path) = req.skr1_path {
            command.env("MQ_SKR1_PATH", skr1_path);
        } else {
            command.env_remove("MQ_SKR1_PATH");
        }
        for (k, v) in &req.otel_env {
            command.env(k, v);
        }
        req.author.apply_env(&mut command);

        let out = run_isolated_with_cancel(
            &mut command,
            Path::new(&req.summary_path),
            None,
            req.timeout_secs.max(1),
            true,
            cancel,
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
            author: GateAuthor::default(),
            schema_version: 1,
            gate_name: "verify".into(),
            cmd: "echo hi".into(),
            worktree: dir.display().to_string(),
            base_sha: Some("base1".into()),
            candidate_sha: Some("cand2".into()),
            analysis_cache_base_dir: None,
            analysis_cache_local_dir: None,
            snapshot_dir: None,
            local_blob_dir: None,
            skr1_path: None,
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
            otel_env: Vec::new(),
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
    fn local_executor_exposes_analysis_cache_base_read_only_for_speculative() {
        let dir = tempfile::tempdir().unwrap();
        let summary_path = dir.path().join("summary.json");
        let base_ac_dir = dir.path().join("mq/analysis-cache/base/main");
        let local_ac_dir = dir.path().join("mq/analysis-cache/candidates/cand2");

        // Speculative gate must NOT create MQ_ANALYSIS_CACHE_BASE_DIR or MQ_ANALYSIS_CACHE_LOCAL_DIR.
        let mut req = sample_req(dir.path(), &summary_path);
        req.cmd = "printf '%s|%s|%s|%s|%s' \"$MQ_TRUST_TIER\" \"$MQ_BASE_SHA\" \"$MQ_HEAD_SHA\" \"$MQ_ANALYSIS_CACHE_BASE_DIR\" \"$MQ_ANALYSIS_CACHE_LOCAL_DIR\"".into();
        req.analysis_cache_base_dir = Some(base_ac_dir.display().to_string());
        req.analysis_cache_local_dir = Some(local_ac_dir.display().to_string());
        req.trust_tier = TrustTier::Speculative;

        let out = LocalShellExecutor.execute(&req).unwrap();
        assert_eq!(out.exit_code, Some(0));
        assert!(!base_ac_dir.exists(), "speculative gate must not create read-only base analysis cache dir");
        assert!(
            !local_ac_dir.exists(),
            "local upper analysis cache dir should be created lazily by Bazel only if used"
        );
        assert_eq!(
            out.output,
            format!(
                "speculative|base1|cand2|{}|{}",
                base_ac_dir.display(),
                local_ac_dir.display()
            )
        );

        // TrustedMain gate is allowed to create MQ_ANALYSIS_CACHE_BASE_DIR.
        req.trust_tier = TrustTier::TrustedMain;
        let out_trusted = LocalShellExecutor.execute(&req).unwrap();
        assert_eq!(out_trusted.exit_code, Some(0));
        assert!(base_ac_dir.is_dir());
        assert!(out_trusted.output.starts_with("trusted_main|"));
    }

    #[cfg(unix)]
    #[test]
    fn local_executor_exposes_snapshot_local_blob_and_sha_env_vars() {
        let dir = tempfile::tempdir().unwrap();
        let summary_path = dir.path().join("summary.json");
        let snap_dir = dir.path().join("nested/mq/snapshots");
        let local_blob_dir = dir.path().join("nested/mq/local-blob");

        let mut req = sample_req(dir.path(), &summary_path);
        req.cmd = "printf '%s|%s|%s|%s|%s|%s' \"$MQ_BASE_SHA\" \"$MQ_HEAD_SHA\" \"$MQ_SNAPSHOT_DIR\" \"$MQ_LOCAL_BLOB_DIR\" \"$MQ_BASE_LOCAL_BLOB_DIR\" \"$MQ_HEAD_LOCAL_BLOB_DIR\"".into();
        req.base_sha = Some("aaaa1111".into());
        req.candidate_sha = Some("bbbb2222".into());
        req.snapshot_dir = Some(snap_dir.display().to_string());
        req.local_blob_dir = Some(local_blob_dir.display().to_string());

        let out = LocalShellExecutor.execute(&req).unwrap();
        assert_eq!(out.exit_code, Some(0));
        assert!(snap_dir.is_dir());
        assert!(local_blob_dir.join("aaaa1111").is_dir());
        assert!(local_blob_dir.join("bbbb2222").is_dir());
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
    }
}
