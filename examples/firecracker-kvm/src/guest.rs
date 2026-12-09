use std::fs;
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::protocol::{VsockControlRequest, VsockControlResponse};

/// Reusable in-process guest handler: applies `patch_diff` without `.git/`, exports `MQ_*` env,
/// executes `req.cmd`, and returns stdout+stderr plus optional `MQ_SUMMARY_JSON` payload.
pub fn execute_guest_control_request(
    req: &VsockControlRequest,
    workdir: &Path,
) -> VsockControlResponse {
    let mut combined_out = String::new();
    if !req.patch_diff.is_empty() {
        let apply_res = Command::new("git")
            .args(["apply", "-"])
            .current_dir(workdir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .and_then(|mut child| {
                if let Some(mut stdin) = child.stdin.take() {
                    let _ = stdin.write_all(&req.patch_diff);
                }
                child.wait_with_output()
            });
        match apply_res {
            Ok(out) if !out.status.success() => {
                let err = String::from_utf8_lossy(&out.stderr);
                return VsockControlResponse {
                    schema_version: 1,
                    exit_code: out.status.code().or(Some(1)),
                    timed_out: false,
                    output: format!("git apply patch failed inside guest: {err}"),
                    summary_json: None,
                    reseeded_entropy: req.entropy_seed_hex.is_some(),
                };
            }
            Err(e) => {
                return VsockControlResponse {
                    schema_version: 1,
                    exit_code: Some(1),
                    timed_out: false,
                    output: format!("failed to spawn git apply inside guest: {e}"),
                    summary_json: None,
                    reseeded_entropy: req.entropy_seed_hex.is_some(),
                };
            }
            Ok(_) => {}
        }
    }

    let tmp_base = workdir.join(format!(".mq-guest-{}", req.batch_number));
    let _ = fs::create_dir_all(&tmp_base);
    let summary_path = tmp_base.join("summary.json");
    let targets_path = tmp_base.join("targets.txt");

    let mut command = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.args(["/C", &req.cmd]);
        c
    } else {
        let mut c = Command::new("sh");
        c.args(["-c", &req.cmd]);
        c
    };
    command
        .current_dir(workdir)
        .env(&req.summary_env_key, &summary_path)
        .env("MQ_WORKERS", req.workers.to_string())
        .env("MQ_BATCH_ID", req.batch_number.to_string())
        .env("MQ_VERIFY_MODE", &req.verify_mode)
        .env("MQ_GUEST_WORKSPACE", &req.guest_workspace)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    if !req.verify_targets.is_empty() {
        let _ = fs::write(&targets_path, format!("{}\n", req.verify_targets.join("\n")));
        command.env("MQ_VERIFY_TARGETS_FILE", &targets_path);
    }
    if let Some(ref seed) = req.entropy_seed_hex {
        command.env("MQ_GUEST_ENTROPY_SEED", seed);
    }
    if let Some(port) = req.rbe_proxy_port {
        command.env("MQ_RBE_VSOCK_PORT", port.to_string());
        command.env("MQ_RBE_PROXY_ADDR", format!("127.0.0.1:{port}"));
    }

    let timeout = Duration::from_secs(req.timeout_secs.max(1));
    let deadline = Instant::now() + timeout;
    let resp = match command.spawn() {
        Ok(mut child) => {
            let mut timed_out = false;
            let exit_code = loop {
                match child.try_wait() {
                    Ok(Some(st)) => break st.code(),
                    Ok(None) if Instant::now() >= deadline => {
                        timed_out = true;
                        let _ = child.kill();
                        let _ = child.wait();
                        break None;
                    }
                    Ok(None) => std::thread::sleep(Duration::from_millis(15)),
                    Err(e) => {
                        combined_out.push_str(&format!("guest wait error: {e}\n"));
                        break Some(1);
                    }
                }
            };
            if let Some(mut out) = child.stdout.take() {
                let mut s = String::new();
                let _ = out.read_to_string(&mut s);
                combined_out.push_str(&s);
            }
            if let Some(mut err) = child.stderr.take() {
                let mut s = String::new();
                let _ = err.read_to_string(&mut s);
                combined_out.push_str(&s);
            }
            let summary_json = fs::read_to_string(&summary_path).ok();
            VsockControlResponse {
                schema_version: 1,
                exit_code,
                timed_out,
                output: combined_out,
                summary_json,
                reseeded_entropy: req.entropy_seed_hex.is_some(),
            }
        }
        Err(e) => VsockControlResponse {
            schema_version: 1,
            exit_code: Some(1),
            timed_out: false,
            output: format!("failed to spawn guest command: {e}"),
            summary_json: None,
            reseeded_entropy: req.entropy_seed_hex.is_some(),
        },
    };
    let _ = fs::remove_dir_all(&tmp_base);
    resp
}
