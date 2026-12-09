use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::engine::config::{AcWritePolicy, FirecrackerConfig};
use crate::engine::executor::{ExecAttestation, GateExecOutput, GateExecRequest, GateExecutor, TrustTier};

const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
const AC_UPDATE_NEEDLE: &[u8] = b"ActionCache/UpdateActionResult";

static NEXT_VM_SEQ: AtomicU64 = AtomicU64::new(1);

/// Control request sent from host coordinator to Firecracker guest agent over `AF_VSOCK`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VsockControlRequest {
    pub schema_version: u32,
    pub vm_id: String,
    pub gate_name: String,
    pub cmd: String,
    pub timeout_secs: u64,
    pub workers: usize,
    pub batch_number: u64,
    pub verify_mode: String,
    #[serde(default)]
    pub verify_targets: Vec<String>,
    pub summary_env_key: String,
    pub guest_workspace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_sha: Option<String>,
    #[serde(default)]
    pub patch_diff: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entropy_seed_hex: Option<String>,
    pub wall_clock_unix_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rbe_proxy_port: Option<u32>,
}

/// Control response returned by the guest agent over `AF_VSOCK`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VsockControlResponse {
    pub schema_version: u32,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub output: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_json: Option<String>,
    #[serde(default)]
    pub reseeded_entropy: bool,
}

/// Check if an initial REAPI HTTP/2 or plain-text frame invokes `ActionCache/UpdateActionResult`.
pub fn payload_contains_ac_update(buf: &[u8]) -> bool {
    if buf.len() < AC_UPDATE_NEEDLE.len() {
        return false;
    }
    buf.windows(AC_UPDATE_NEEDLE.len())
        .any(|w| w == AC_UPDATE_NEEDLE)
}

/// Write one length-prefixed JSON frame (`4-byte BE length + payload`).
pub fn write_framed_json<W: Write, T: Serialize>(w: &mut W, value: &T) -> Result<()> {
    let payload = serde_json::to_vec(value)?;
    if payload.len() > MAX_FRAME_BYTES {
        bail!("vsock payload size {} exceeds {} byte limit", payload.len(), MAX_FRAME_BYTES);
    }
    let len_be = (payload.len() as u32).to_be_bytes();
    w.write_all(&len_be)?;
    w.write_all(&payload)?;
    w.flush()?;
    Ok(())
}

/// Read one length-prefixed JSON frame (`4-byte BE length + payload`), bounded by `MAX_FRAME_BYTES`.
pub fn read_framed_json<R: Read, T: for<'de> Deserialize<'de>>(r: &mut R) -> Result<T> {
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_BYTES {
        bail!("invalid vsock frame length {len}");
    }
    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload)?;
    Ok(serde_json::from_slice(&payload)?)
}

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
        unix_impl::execute_unix(&self.cfg, req)
    }

    #[cfg(not(unix))]
    fn execute(&self, _req: &GateExecRequest<'_>) -> Result<GateExecOutput> {
        bail!("firecracker_vsock executor requires a Unix host with AF_UNIX sockets")
    }
}

/// Reusable in-process guest handler: applies `patch_diff` without `.git/`, exports `MQ_*` env,
/// executes `req.cmd`, and returns stdout+stderr plus optional `MQ_SUMMARY_JSON` payload.
pub fn execute_guest_control_request(req: &VsockControlRequest, workdir: &Path) -> VsockControlResponse {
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

#[cfg(unix)]
mod unix_impl {
    use super::*;
    use std::io::ErrorKind;
    use std::net::{Shutdown, TcpStream};
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::os::unix::process::CommandExt;

    /// Connect to Firecracker's host-side vsock UDS and issue `CONNECT <port>\n` -> `OK ...\n`,
    /// retrying transient post-snapshot re-activation EOFs/resets until `timeout`.
    pub fn connect_firecracker_vsock(
        uds_path: &Path,
        port: u32,
        timeout: Duration,
    ) -> Result<UnixStream> {
        let deadline = Instant::now() + timeout.max(Duration::from_secs(1));
        loop {
            let mut stream = match UnixStream::connect(uds_path) {
                Ok(s) => s,
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::NotFound
                            | ErrorKind::ConnectionRefused
                            | ErrorKind::WouldBlock
                            | ErrorKind::ConnectionReset
                    ) && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(25));
                    continue;
                }
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!("failed to connect to Firecracker vsock UDS {}", uds_path.display())
                    });
                }
            };

            let rw_timeout = timeout.max(Duration::from_secs(1));
            stream.set_read_timeout(Some(rw_timeout))?;
            stream.set_write_timeout(Some(rw_timeout))?;

            let handshake = format!("CONNECT {port}\n");
            if let Err(e) = stream.write_all(handshake.as_bytes()).and_then(|()| stream.flush()) {
                if Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(25));
                    continue;
                }
                return Err(e).with_context(|| {
                    format!("failed writing Firecracker vsock CONNECT {port} handshake")
                });
            }

            // Read single handshake line byte-by-byte so we never over-read the framed payload.
            let mut line = Vec::with_capacity(64);
            let mut byte = [0u8; 1];
            let mut transient_eof = false;
            loop {
                match stream.read(&mut byte) {
                    Ok(0) => {
                        transient_eof = true;
                        break;
                    }
                    Ok(_) => {
                        if byte[0] == b'\n' {
                            break;
                        }
                        line.push(byte[0]);
                        if line.len() > 256 {
                            bail!("Firecracker vsock handshake line exceeded 256 bytes");
                        }
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            ErrorKind::WouldBlock
                                | ErrorKind::TimedOut
                                | ErrorKind::ConnectionReset
                                | ErrorKind::BrokenPipe
                        ) =>
                    {
                        transient_eof = true;
                        break;
                    }
                    Err(e) => {
                        return Err(e).with_context(|| {
                            format!("failed reading Firecracker vsock CONNECT {port} ack")
                        });
                    }
                }
            }

            if transient_eof {
                if Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(25));
                    continue;
                }
                bail!("EOF waiting for Firecracker vsock CONNECT OK on port {port}");
            }

            let ack = String::from_utf8_lossy(&line);
            if !ack.starts_with("OK ") {
                if Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(25));
                    continue;
                }
                bail!("Firecracker vsock CONNECT {port} rejected: '{ack}'");
            }
            return Ok(stream);
        }
    }

    /// Host-side guest->host vsock RBE proxy enforcing speculative ActionCache write policy.
    pub struct RbeVsockProxy {
        sock_path: PathBuf,
        stop: Arc<AtomicBool>,
        blocked_ac_writes: Arc<AtomicUsize>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl RbeVsockProxy {
        pub fn start(
            vsock_uds_path: &Path,
            proxy_port: u32,
            upstream_addr: Option<String>,
            trust_tier: TrustTier,
            policy: AcWritePolicy,
        ) -> Result<Self> {
            let sock_path = PathBuf::from(format!("{}_{}", vsock_uds_path.display(), proxy_port));
            let _ = fs::remove_file(&sock_path);
            let listener = UnixListener::bind(&sock_path).with_context(|| {
                format!("failed to bind RBE vsock proxy at {}", sock_path.display())
            })?;
            listener.set_nonblocking(true)?;

            let stop = Arc::new(AtomicBool::new(false));
            let blocked_ac_writes = Arc::new(AtomicUsize::new(0));
            let stop_c = Arc::clone(&stop);
            let blocked_c = Arc::clone(&blocked_ac_writes);

            let handle = std::thread::spawn(move || {
                while !stop_c.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let up = upstream_addr.clone();
                            let b_cnt = Arc::clone(&blocked_c);
                            std::thread::spawn(move || {
                                handle_rbe_proxy_conn(stream, up.as_deref(), trust_tier, policy, &b_cnt);
                            });
                        }
                        Err(e) if e.kind() == ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(15));
                        }
                        Err(_) => break,
                    }
                }
            });

            Ok(Self {
                sock_path,
                stop,
                blocked_ac_writes,
                handle: Some(handle),
            })
        }

        pub fn blocked_ac_writes(&self) -> usize {
            self.blocked_ac_writes.load(Ordering::Relaxed)
        }
    }

    impl Drop for RbeVsockProxy {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
            let _ = fs::remove_file(&self.sock_path);
        }
    }

    fn handle_rbe_proxy_conn(
        mut client: UnixStream,
        upstream_addr: Option<&str>,
        trust_tier: TrustTier,
        policy: AcWritePolicy,
        blocked_ac_writes: &AtomicUsize,
    ) {
        let _ = client.set_nonblocking(false);
        let _ = client.set_read_timeout(Some(Duration::from_secs(5)));

        let mut head = vec![0u8; 8192];
        let Ok(n) = client.read(&mut head) else {
            return;
        };
        if n == 0 {
            return;
        }
        let first_chunk = &head[..n];

        if trust_tier == TrustTier::Speculative
            && policy == AcWritePolicy::Block
            && payload_contains_ac_update(first_chunk)
        {
            blocked_ac_writes.fetch_add(1, Ordering::Relaxed);
            let _ = client.shutdown(Shutdown::Both);
            return;
        }

        let Some(addr) = upstream_addr else {
            let _ = client.shutdown(Shutdown::Both);
            return;
        };
        let Ok(mut upstream) = TcpStream::connect(addr) else {
            let _ = client.shutdown(Shutdown::Both);
            return;
        };
        if upstream.write_all(first_chunk).is_err() {
            return;
        }
        let _ = client.set_read_timeout(None);

        let Ok(mut client_r) = client.try_clone() else {
            return;
        };
        let Ok(mut upstream_w) = upstream.try_clone() else {
            return;
        };
        std::thread::scope(|s| {
            let t1 = s.spawn(move || {
                let _ = std::io::copy(&mut client_r, &mut upstream_w);
                let _ = upstream_w.shutdown(Shutdown::Write);
            });
            let _ = std::io::copy(&mut upstream, &mut client);
            let _ = client.shutdown(Shutdown::Write);
            let _ = t1.join();
        });
    }

    /// Issue a minimal HTTP/1.1 PUT against Firecracker's local API Unix domain socket
    /// without waiting for EOF on keep-alive responses.
    pub fn firecracker_put_unix(api_sock: &Path, path: &str, json_body: &str) -> Result<()> {
        let mut sock = UnixStream::connect(api_sock).with_context(|| {
            format!("failed to connect to Firecracker API socket {}", api_sock.display())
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
        pub(super) child: Option<Child>,
        pub(super) vm_dir: Option<PathBuf>,
        pub(super) proxy: Option<RbeVsockProxy>,
        pub(super) vsock_uds_path: PathBuf,
        pub(super) cleanup_vsock_uds: bool,
        pub(super) vm_id: String,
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

    pub fn prepare_vm(
        cfg: &FirecrackerConfig,
        req: &GateExecRequest<'_>,
    ) -> Result<FirecrackerVmGuard> {
        let seq = NEXT_VM_SEQ.fetch_add(1, Ordering::Relaxed);
        let vm_id = format!("fc-b{}-{}", req.batch_number, seq);

        if let Some(ref existing_uds) = cfg
            .vsock_uds_path
            .as_ref()
            .filter(|s| !s.trim().is_empty())
        {
            let uds_path = PathBuf::from(existing_uds);
            let proxy = start_proxy_if_configured(cfg, &uds_path, req.trust_tier)?;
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

        let mut cmd = if let Some(ref jailer) = cfg.jailer_bin.as_ref().filter(|s| !s.is_empty())
        {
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

        let proxy = start_proxy_if_configured(cfg, &uds_path, req.trust_tier)?;
        let guard = FirecrackerVmGuard {
            child: Some(child),
            vm_dir: Some(vm_dir),
            proxy,
            vsock_uds_path: uds_path.clone(),
            cleanup_vsock_uds: custom_uds.is_some(),
            vm_id,
        };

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

        // Wait briefly for Firecracker to re-expose v.sock (guard drops & kills on timeout).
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

    pub fn execute_unix(
        cfg: &FirecrackerConfig,
        req: &GateExecRequest<'_>,
    ) -> Result<GateExecOutput> {
        let guard = prepare_vm(cfg, req).context("prepare Firecracker microVM")?;
        let patch_diff = compute_git_patch(req.worktree, req.base_sha, req.candidate_sha);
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
            gate_name: req.gate_name.to_string(),
            cmd: req.cmd.to_string(),
            timeout_secs: req.timeout_secs.max(1),
            workers: req.workers,
            batch_number: req.batch_number,
            verify_mode: req.verify_mode.to_string(),
            verify_targets: req.verify_targets.to_vec(),
            summary_env_key: req.summary_env_key.to_string(),
            guest_workspace: cfg.guest_workspace.clone(),
            base_sha: req.base_sha.map(ToOwned::to_owned),
            candidate_sha: req.candidate_sha.map(ToOwned::to_owned),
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
        let mut stream = connect_firecracker_vsock(&guard.vsock_uds_path, cfg.control_port, timeout)
            .with_context(|| {
                format!(
                    "connect Firecracker vsock {}:{}",
                    guard.vsock_uds_path.display(),
                    cfg.control_port
                )
            })?;
        write_framed_json(&mut stream, &ctrl_req).context("write Firecracker vsock control request")?;
        let ctrl_resp: VsockControlResponse =
            read_framed_json(&mut stream).context("read Firecracker vsock control response")?;

        let ac_write_blocked = guard.ac_write_blocked();
        let vm_id = guard.vm_id.clone();

        Ok(GateExecOutput {
            exit_code: ctrl_resp.exit_code,
            timed_out: ctrl_resp.timed_out,
            output: ctrl_resp.output.into_bytes(),
            summary_bytes: ctrl_resp.summary_json.map(String::into_bytes),
            attestation: Some(ExecAttestation {
                executor: "firecracker_vsock".into(),
                vm_id: Some(vm_id),
                base_sha: req.base_sha.map(ToOwned::to_owned),
                candidate_sha: req.candidate_sha.map(ToOwned::to_owned),
                trust_tier: req.trust_tier,
                ac_write_blocked,
            }),
        })
    }
}

#[cfg(unix)]
pub use unix_impl::{connect_firecracker_vsock, firecracker_put_unix, RbeVsockProxy};

fn compute_git_patch(worktree: &Path, base_sha: Option<&str>, candidate_sha: Option<&str>) -> Vec<u8> {
    let (Some(base), Some(cand)) = (base_sha, candidate_sha) else {
        return Vec::new();
    };
    if base == cand {
        return Vec::new();
    }
    Command::new("git")
        .args(["-C", &worktree.display().to_string(), "diff", "--binary", base, cand])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| o.stdout)
        .unwrap_or_default()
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::os::unix::net::{UnixListener, UnixStream};

    fn short_tmp() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("mqfc")
            .tempdir_in("/tmp")
            .expect("create short /tmp dir")
    }

    fn read_connect_line(stream: &mut UnixStream) -> String {
        let mut line = Vec::new();
        let mut b = [0u8; 1];
        while stream.read(&mut b).unwrap_or(0) == 1 {
            if b[0] == b'\n' {
                break;
            }
            line.push(b[0]);
        }
        String::from_utf8(line).unwrap()
    }

    #[test]
    fn vsock_connect_handshake_and_framed_roundtrip() {
        let dir = short_tmp();
        let uds = dir.path().join("v.sock");
        let listener = UnixListener::bind(&uds).unwrap();

        let server = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let hs = read_connect_line(&mut conn);
            assert_eq!(hs, "CONNECT 5200");
            conn.write_all(b"OK 10007\n").unwrap();
            conn.flush().unwrap();

            let req: VsockControlRequest = read_framed_json(&mut conn).unwrap();
            assert_eq!(req.verify_mode, "scoped");
            assert_eq!(req.verify_targets, vec!["//site:smoke_test"]);
            assert!(req.entropy_seed_hex.as_ref().is_some_and(|s| s.len() == 64));

            let resp = VsockControlResponse {
                schema_version: 1,
                exit_code: Some(0),
                timed_out: false,
                output: "guest ok\n".into(),
                summary_json: Some(r#"{"passed_targets":["//site:smoke_test"]}"#.into()),
                reseeded_entropy: true,
            };
            write_framed_json(&mut conn, &resp).unwrap();
        });

        let cfg = FirecrackerConfig {
            vsock_uds_path: Some(uds.display().to_string()),
            control_port: 5200,
            reseed_entropy: true,
            ..Default::default()
        };
        let exec = FirecrackerVsockExecutor::new(cfg);
        let summary_path = dir.path().join("summary.json");
        let targets = vec!["//site:smoke_test".to_string()];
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
                batch_number: 42,
                verify_mode: "scoped",
                targets_file: None,
                verify_targets: &targets,
                changed_paths: &[],
                trust_tier: TrustTier::Speculative,
            })
            .unwrap();

        server.join().unwrap();
        assert_eq!(out.exit_code, Some(0));
        assert!(!out.timed_out);
        assert_eq!(out.output, b"guest ok\n");
        assert_eq!(
            out.summary_bytes.as_deref(),
            Some(br#"{"passed_targets":["//site:smoke_test"]}"#.as_slice())
        );
        let att = out.attestation.unwrap();
        assert_eq!(att.executor, "firecracker_vsock");
        assert_eq!(att.trust_tier, TrustTier::Speculative);
        assert_eq!(att.base_sha.as_deref(), Some("base1"));
    }

    #[test]
    fn vsock_rbe_proxy_blocks_speculative_ac_writes_and_allows_reads() {
        let dir = short_tmp();
        let uds = dir.path().join("v.sock");
        let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
        let up_addr = upstream.local_addr().unwrap();

        let up_hits = Arc::new(AtomicUsize::new(0));
        let up_hits_c = Arc::clone(&up_hits);
        let up_thread = std::thread::spawn(move || {
            if let Ok((mut s, _)) = upstream.accept() {
                up_hits_c.fetch_add(1, Ordering::Relaxed);
                let mut buf = [0u8; 256];
                let n = s.read(&mut buf).unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                assert!(req.contains("GetActionResult"));
                let _ = s.write_all(b"UPSTREAM_READ_OK");
            }
        });

        let proxy = RbeVsockProxy::start(
            &uds,
            5201,
            Some(up_addr.to_string()),
            TrustTier::Speculative,
            AcWritePolicy::Block,
        )
        .unwrap();
        let proxy_sock = dir.path().join("v.sock_5201");

        // 1. UpdateActionResult must be blocked before any byte hits upstream.
        let mut s_write = UnixStream::connect(&proxy_sock).unwrap();
        s_write
            .write_all(b"POST /build.bazel.remote.execution.v2.ActionCache/UpdateActionResult HTTP/2\r\n")
            .unwrap();
        let mut reply_w = Vec::new();
        let _ = s_write.read_to_end(&mut reply_w);
        assert!(reply_w.is_empty());

        // 2. GetActionResult must forward cleanly.
        let mut s_read = UnixStream::connect(&proxy_sock).unwrap();
        s_read
            .write_all(b"POST /build.bazel.remote.execution.v2.ActionCache/GetActionResult HTTP/2\r\n")
            .unwrap();
        let _ = s_read.shutdown(std::net::Shutdown::Write);
        let mut reply_r = Vec::new();
        s_read.read_to_end(&mut reply_r).unwrap();
        assert_eq!(reply_r, b"UPSTREAM_READ_OK");

        up_thread.join().unwrap();
        assert_eq!(proxy.blocked_ac_writes(), 1);
        assert_eq!(up_hits.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn vsock_rbe_proxy_allows_ac_writes_for_trusted_main_tier() {
        let dir = short_tmp();
        let uds = dir.path().join("v.sock");
        let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
        let up_addr = upstream.local_addr().unwrap();

        let up_thread = std::thread::spawn(move || {
            let (mut s, _) = upstream.accept().unwrap();
            let mut buf = [0u8; 256];
            let n = s.read(&mut buf).unwrap();
            assert!(payload_contains_ac_update(&buf[..n]));
            let _ = s.write_all(b"TRUSTED_WRITE_OK");
        });

        let proxy = RbeVsockProxy::start(
            &uds,
            5201,
            Some(up_addr.to_string()),
            TrustTier::TrustedMain,
            AcWritePolicy::Block,
        )
        .unwrap();
        let proxy_sock = dir.path().join("v.sock_5201");

        let mut s_write = UnixStream::connect(&proxy_sock).unwrap();
        s_write
            .write_all(b"POST /build.bazel.remote.execution.v2.ActionCache/UpdateActionResult HTTP/2\r\n")
            .unwrap();
        let _ = s_write.shutdown(std::net::Shutdown::Write);
        let mut reply = Vec::new();
        s_write.read_to_end(&mut reply).unwrap();
        assert_eq!(reply, b"TRUSTED_WRITE_OK");
        assert_eq!(proxy.blocked_ac_writes(), 0);
        up_thread.join().unwrap();
    }

    #[test]
    fn firecracker_snapshot_load_http_over_uds_and_raii_cleanup() {
        let dir = short_tmp();
        let api_sock = dir.path().join("a.sock");
        let listener = UnixListener::bind(&api_sock).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

        let srv = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let mut buf = [0u8; 2048];
            let n = conn.read(&mut buf).unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            assert!(req.starts_with("PUT /snapshot/load HTTP/1.1\r\n"), "{req}");
            assert!(req.contains(r#""resume_vm":true"#), "{req}");
            assert!(req.contains(r#""snapshot_path":"/snap""#), "{req}");
            assert!(req.contains(r#""backend_path":"/mem""#), "{req}");
            assert!(req.contains(r#""backend_type":"File""#), "{req}");
            conn.write_all(b"HTTP/1.1 204 No Content\r\nServer: Firecracker\r\n\r\n")
                .unwrap();
            // Intentionally keep the keep-alive connection open until client returns.
            let _ = done_rx.recv_timeout(Duration::from_secs(5));
        });

        let body = serde_json::json!({
            "snapshot_path": "/snap",
            "mem_backend": {
                "backend_path": "/mem",
                "backend_type": "File"
            },
            "enable_diff_snapshots": false,
            "resume_vm": true
        })
        .to_string();
        firecracker_put_unix(&api_sock, "/snapshot/load", &body).unwrap();
        let _ = done_tx.send(());
        srv.join().unwrap();

        // Verify RAII guard removes ephemeral runtime dir cleanly on drop.
        let owned_dir = dir.path().join("vm-cleanup");
        fs::create_dir_all(&owned_dir).unwrap();
        {
            let _guard = unix_impl::FirecrackerVmGuard {
                child: None,
                vm_dir: Some(owned_dir.clone()),
                proxy: None,
                vsock_uds_path: owned_dir.join("v.sock"),
                cleanup_vsock_uds: false,
                vm_id: "vm-cleanup".into(),
            };
            assert!(owned_dir.exists());
        }
        assert!(!owned_dir.exists());
    }
}
