use anyhow::{bail, Context, Result};
use git_mq::engine::executor::TrustTier;
use std::fs;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::config::FirecrackerConfig;
use crate::proxy::RbeVsockProxy;

static NEXT_VM_SEQ: AtomicU64 = AtomicU64::new(1);

/// Issue a minimal HTTP/1.1 PUT against Firecracker's local API Unix domain socket
/// without waiting for EOF on keep-alive responses.
pub fn firecracker_put_unix(api_sock: &Path, path: &str, json_body: &str) -> Result<()> {
    let mut sock = UnixStream::connect(api_sock).with_context(|| {
        format!(
            "failed to connect to Firecracker API socket {}",
            api_sock.display()
        )
    })?;
    sock.set_read_timeout(Some(Duration::from_secs(15)))?;
    sock.set_write_timeout(Some(Duration::from_secs(15)))?;

    let req = format!(
        "PUT {path} HTTP/1.1\r\nHost: localhost\r\nAccept: application/json\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        json_body.len(),
        json_body
    );
    sock.write_all(req.as_bytes())
        .and_then(|()| sock.flush())
        .with_context(|| format!("failed writing Firecracker PUT {path}"))?;

    let mut buf: Vec<u8> = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() >= 64 * 1024 {
            bail!("Firecracker PUT {path} headers exceeded 64 KiB");
        }
        let n = sock
            .read(&mut chunk)
            .with_context(|| format!("failed reading Firecracker PUT {path} headers"))?;
        if n == 0 {
            bail!(
                "unexpected EOF reading Firecracker PUT {path} headers: {}",
                String::from_utf8_lossy(&buf)
            );
        }
        buf.extend_from_slice(&chunk[..n]);
    };

    let headers = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let status_line = headers.lines().next().unwrap_or("");
    if status_line.contains(" 204 ") {
        return Ok(());
    }

    let content_length = headers
        .lines()
        .skip(1)
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            if k.trim().eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);

    let body_start = header_end + 4;
    while buf.len() - body_start < content_length {
        let n = sock
            .read(&mut chunk)
            .with_context(|| format!("failed reading Firecracker PUT {path} body"))?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }

    let body = String::from_utf8_lossy(&buf[body_start..]);
    if !status_line.contains(" 200 ") && !status_line.contains(" 204 ") {
        bail!("Firecracker PUT {path} failed: '{status_line}' body={body}");
    }
    Ok(())
}

/// RAII guard owning an ephemeral Firecracker microVM child process + temp directory.
pub struct FirecrackerVmGuard {
    pub child: Option<Child>,
    pub vm_dir: Option<PathBuf>,
    pub proxy: Option<RbeVsockProxy>,
    pub vsock_uds_path: PathBuf,
    pub cleanup_vsock_uds: bool,
    pub vm_id: String,
}

impl FirecrackerVmGuard {
    pub fn ac_write_blocked(&self) -> bool {
        self.proxy
            .as_ref()
            .is_some_and(|p| p.blocked_ac_writes() > 0)
    }
}

impl Drop for FirecrackerVmGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let pgid = child.id() as libc::pid_t;
            unsafe {
                libc::kill(-pgid, libc::SIGTERM);
            }
            std::thread::sleep(Duration::from_millis(50));
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
            let _ = child.wait();
        }
        drop(self.proxy.take());
        if self.cleanup_vsock_uds {
            let _ = fs::remove_file(&self.vsock_uds_path);
        }
        if let Some(dir) = self.vm_dir.take() {
            let _ = fs::remove_dir_all(&dir);
        }
    }
}

/// Spawn or connect to an ephemeral Firecracker microVM and start the RBE vsock proxy if configured.
pub fn prepare_vm(
    cfg: &FirecrackerConfig,
    batch_number: u64,
    trust_tier: TrustTier,
) -> Result<FirecrackerVmGuard> {
    let seq = NEXT_VM_SEQ.fetch_add(1, Ordering::Relaxed);
    let vm_id = format!("fc-b{batch_number}-{seq}");

    if let Some(ref existing_uds) = cfg
        .vsock_uds_path
        .as_ref()
        .filter(|s| !s.trim().is_empty())
    {
        let uds_path = PathBuf::from(existing_uds);
        let proxy = start_proxy_if_configured(cfg, &uds_path, trust_tier)?;
        return Ok(FirecrackerVmGuard {
            child: None,
            vm_dir: None,
            proxy,
            vsock_uds_path: uds_path,
            cleanup_vsock_uds: false,
            vm_id,
        });
    }

    let vm_dir = PathBuf::from(&cfg.runtime_dir).join(&vm_id);
    fs::create_dir_all(&vm_dir)?;
    let api_sock = vm_dir.join("a.sock");
    let custom_uds = cfg
        .snapshot_vsock_uds_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let uds_path = custom_uds
        .map(PathBuf::from)
        .unwrap_or_else(|| vm_dir.join("v.sock"));
    if let Some(parent) = uds_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let _ = fs::remove_file(&uds_path);

    let mut guard = FirecrackerVmGuard {
        child: None,
        vm_dir: Some(vm_dir.clone()),
        proxy: None,
        vsock_uds_path: uds_path.clone(),
        cleanup_vsock_uds: custom_uds.is_some(),
        vm_id: vm_id.clone(),
    };

    if let (Some(base), Some(clone_cmd)) = (
        cfg.rootfs_base_path.as_deref().filter(|s| !s.is_empty()),
        cfg.cow_clone_cmd.as_deref().filter(|s| !s.is_empty()),
    ) {
        let dest = cfg
            .snapshot_rootfs_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| vm_dir.join("root.ext4"));
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        let rendered = clone_cmd
            .replace("{base}", base)
            .replace("{dest}", &dest.display().to_string());
        let st = Command::new("sh")
            .args(["-c", &rendered])
            .status()
            .with_context(|| format!("failed to run cow_clone_cmd: {rendered}"))?;
        if !st.success() {
            bail!("cow_clone_cmd failed with status {st}");
        }
    }

    guard.proxy = start_proxy_if_configured(cfg, &uds_path, trust_tier)?;

    let mut cmd = if let Some(ref jailer) = cfg.jailer_bin.as_ref().filter(|s| !s.is_empty()) {
        let mut c = Command::new(jailer);
        c.args(["--id", &vm_id, "--exec-file", &cfg.firecracker_bin]);
        c
    } else {
        let mut c = Command::new(&cfg.firecracker_bin);
        c.args(["--api-sock", &api_sock.display().to_string()]);
        c
    };
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn Firecracker binary '{}'", cfg.firecracker_bin))?;
    guard.child = Some(child);

    let deadline = Instant::now() + Duration::from_secs(cfg.connect_timeout_secs.max(1));
    while !api_sock.exists() {
        if Instant::now() >= deadline {
            bail!("timed out waiting for Firecracker API socket {}", api_sock.display());
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let load_body = serde_json::json!({
        "snapshot_path": cfg.snapshot_path,
        "mem_backend": {
            "backend_path": cfg.mem_file_path,
            "backend_type": "File",
        },
        "enable_diff_snapshots": false,
        "resume_vm": true,
    })
    .to_string();
    firecracker_put_unix(&api_sock, "/snapshot/load", &load_body)?;

    while !guard.vsock_uds_path.exists() {
        if Instant::now() >= deadline {
            bail!(
                "timed out waiting for Firecracker vsock UDS {}",
                guard.vsock_uds_path.display()
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    Ok(guard)
}

fn start_proxy_if_configured(
    cfg: &FirecrackerConfig,
    uds_path: &Path,
    trust_tier: TrustTier,
) -> Result<Option<RbeVsockProxy>> {
    let Some(upstream) = cfg
        .rbe_upstream_addr
        .as_ref()
        .filter(|s| !s.trim().is_empty())
    else {
        return Ok(None);
    };
    let proxy = RbeVsockProxy::start(
        uds_path,
        cfg.rbe_proxy_port,
        Some(upstream.clone()),
        trust_tier,
        cfg.speculative_ac_policy,
    )?;
    Ok(Some(proxy))
}
