use anyhow::{Context, Result};
use git_mq::engine::executor::TrustTier;
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::config::AcWritePolicy;
use crate::protocol::{payload_contains_ac_update, AC_UPDATE_NEEDLE_LEN};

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

    let inspect_writes = trust_tier == TrustTier::Speculative && policy == AcWritePolicy::Block;
    if inspect_writes && payload_contains_ac_update(first_chunk) {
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

    let overlap_cap = AC_UPDATE_NEEDLE_LEN.saturating_sub(1);
    let initial_tail = if inspect_writes && overlap_cap > 0 {
        let start = first_chunk.len().saturating_sub(overlap_cap);
        first_chunk[start..].to_vec()
    } else {
        Vec::new()
    };

    let Ok(mut client_r) = client.try_clone() else {
        return;
    };
    let Ok(mut upstream_w) = upstream.try_clone() else {
        return;
    };
    std::thread::scope(|s| {
        let t1 = s.spawn(move || {
            let mut overlap = initial_tail;
            let mut buf = [0u8; 8192];
            while let Ok(n) = client_r.read(&mut buf) {
                if n == 0 {
                    break;
                }
                let chunk = &buf[..n];
                if inspect_writes {
                    let mut combined = Vec::with_capacity(overlap.len() + chunk.len());
                    combined.extend_from_slice(&overlap);
                    combined.extend_from_slice(chunk);
                    if payload_contains_ac_update(&combined) {
                        blocked_ac_writes.fetch_add(1, Ordering::Relaxed);
                        let _ = upstream_w.shutdown(Shutdown::Both);
                        let _ = client_r.shutdown(Shutdown::Both);
                        return;
                    }
                    let tail_len = combined.len().min(overlap_cap);
                    overlap.clear();
                    overlap.extend_from_slice(&combined[combined.len() - tail_len..]);
                }
                if upstream_w.write_all(chunk).is_err() {
                    break;
                }
            }
            let _ = upstream_w.shutdown(Shutdown::Write);
        });
        let _ = std::io::copy(&mut upstream, &mut client);
        let _ = client.shutdown(Shutdown::Write);
        let _ = t1.join();
    });
}
