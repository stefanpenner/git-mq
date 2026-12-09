use anyhow::{bail, Result};
use git_mq::engine::executor::{
    ExecAttestation, ExecutorRequestV1, ExecutorResponseV1, GateExecOutput, GateExecRequest,
    GateExecutor, TrustTier,
};
use std::path::Path;
use std::process::Command;

use crate::config::FirecrackerConfig;

/// Firecracker microVM + UDS-bridged `AF_VSOCK` gate executor.
#[derive(Debug, Clone)]
pub struct FirecrackerVsockExecutor {
    cfg: FirecrackerConfig,
}

impl FirecrackerVsockExecutor {
    pub fn new(cfg: FirecrackerConfig) -> Self {
        Self { cfg }
    }
}

impl GateExecutor for FirecrackerVsockExecutor {
    fn name(&self) -> &'static str {
        "firecracker_vsock"
    }

    #[cfg(unix)]
    fn execute(&self, req: &GateExecRequest<'_>) -> Result<GateExecOutput> {
        let wire_req = ExecutorRequestV1::from_gate_request(req);
        let resp = execute_executor_request_v1(&self.cfg, &wire_req)?;
        Ok(GateExecOutput {
            exit_code: resp.exit_code,
            timed_out: resp.timed_out,
            output: resp.output.into_bytes(),
            summary_bytes: resp.summary_json.map(String::into_bytes),
            attestation: resp.attestation,
        })
    }

    #[cfg(not(unix))]
    fn execute(&self, _req: &GateExecRequest<'_>) -> Result<GateExecOutput> {
        bail!("firecracker_vsock executor requires a Unix host with AF_UNIX sockets")
    }
}

/// Execute one `ExecutorRequestV1` inside a Firecracker microVM and return `ExecutorResponseV1`.
pub fn execute_executor_request_v1(
    cfg: &FirecrackerConfig,
    req: &ExecutorRequestV1,
) -> Result<ExecutorResponseV1> {
    if req.schema_version != 1 {
        bail!(
            "unsupported ExecutorRequestV1 schema_version {} (expected 1)",
            req.schema_version
        );
    }
    cfg.validate()?;

    #[cfg(unix)]
    {
        unix_impl::execute_unix(cfg, req)
    }
    #[cfg(not(unix))]
    {
        let _ = (cfg, req);
        bail!("firecracker_vsock executor requires a Unix host with AF_UNIX sockets")
    }
}

#[cfg(unix)]
mod unix_impl {
    use super::*;
    use anyhow::Context;
    use std::fs;
    use std::io::Read;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use crate::protocol::{read_framed_json, write_framed_json, VsockControlRequest, VsockControlResponse};
    use crate::vm::prepare_vm;
    use crate::vsock::connect_firecracker_vsock;

    pub fn execute_unix(
        cfg: &FirecrackerConfig,
        req: &ExecutorRequestV1,
    ) -> Result<ExecutorResponseV1> {
        let trust_tier: TrustTier = req.trust_tier;
        let guard = prepare_vm(cfg, req.batch_number, trust_tier)
            .context("prepare Firecracker microVM")?;
        let patch_diff = compute_git_patch(
            Path::new(&req.worktree),
            req.base_sha.as_deref(),
            req.candidate_sha.as_deref(),
        )
        .context("compute git diff patch for Firecracker guest")?;
        let entropy_seed_hex = if cfg.reseed_entropy {
            Some(generate_entropy_seed_hex())
        } else {
            None
        };
        let wall_clock_unix_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let ctrl_req = VsockControlRequest {
            schema_version: 1,
            vm_id: guard.vm_id.clone(),
            gate_name: req.gate_name.clone(),
            cmd: req.cmd.clone(),
            timeout_secs: req.timeout_secs.max(1),
            workers: req.workers,
            batch_number: req.batch_number,
            verify_mode: req.verify_mode.clone(),
            verify_targets: req.verify_targets.clone(),
            summary_env_key: req.summary_env_key.clone(),
            guest_workspace: cfg.guest_workspace.clone(),
            base_sha: req.base_sha.clone(),
            candidate_sha: req.candidate_sha.clone(),
            patch_diff,
            entropy_seed_hex,
            wall_clock_unix_secs,
            rbe_proxy_port: cfg.rbe_upstream_addr.as_ref().map(|_| cfg.rbe_proxy_port),
        };

        let timeout = Duration::from_secs(
            req.timeout_secs
                .max(cfg.connect_timeout_secs)
                .saturating_add(5),
        );
        let mut stream =
            connect_firecracker_vsock(&guard.vsock_uds_path, cfg.control_port, timeout)
                .with_context(|| {
                    format!(
                        "connect Firecracker vsock {}:{}",
                        guard.vsock_uds_path.display(),
                        cfg.control_port
                    )
                })?;
        write_framed_json(&mut stream, &ctrl_req)
            .context("write Firecracker vsock control request")?;
        let ctrl_resp: VsockControlResponse =
            read_framed_json(&mut stream).context("read Firecracker vsock control response")?;
        if ctrl_resp.schema_version != 1 {
            bail!(
                "unsupported VsockControlResponse schema_version {} (expected 1)",
                ctrl_resp.schema_version
            );
        }

        let ac_write_blocked = guard.ac_write_blocked();
        let vm_id = guard.vm_id.clone();

        Ok(ExecutorResponseV1 {
            schema_version: 1,
            exit_code: ctrl_resp.exit_code,
            timed_out: ctrl_resp.timed_out,
            output: ctrl_resp.output,
            summary_json: ctrl_resp.summary_json,
            attestation: Some(ExecAttestation {
                executor: "firecracker_vsock".into(),
                vm_id: Some(vm_id),
                base_sha: req.base_sha.clone(),
                candidate_sha: req.candidate_sha.clone(),
                trust_tier,
                ac_write_blocked,
            }),
        })
    }

    fn compute_git_patch(
        worktree: &Path,
        base_sha: Option<&str>,
        candidate_sha: Option<&str>,
    ) -> Result<Vec<u8>> {
        let (Some(base), Some(cand)) = (base_sha, candidate_sha) else {
            return Ok(Vec::new());
        };
        if base == cand {
            return Ok(Vec::new());
        }
        let out = Command::new("git")
            .args([
                "-C",
                &worktree.display().to_string(),
                "diff",
                "--binary",
                base,
                cand,
            ])
            .output()
            .with_context(|| format!("failed to spawn git diff {base}..{cand}"))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            bail!(
                "git diff --binary {base} {cand} failed ({}): {}",
                out.status,
                stderr.trim()
            );
        }
        Ok(out.stdout)
    }

    fn generate_entropy_seed_hex() -> String {
        let mut bytes = [0u8; 32];
        if let Ok(mut f) = fs::File::open("/dev/urandom") {
            if f.read_exact(&mut bytes).is_ok() {
                return bytes.iter().map(|b| format!("{b:02x}")).collect();
            }
        }
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let pid = std::process::id();
        format!("{nanos:032x}{pid:032x}")
    }
}

#[cfg(not(unix))]
#[allow(dead_code)]
fn unused_imports_guard() {
    let _ = Path::new(".");
    let _ = Command::new("true");
}
