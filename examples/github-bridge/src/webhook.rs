use anyhow::{Context, Result};
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::bridge::Bridge;
use crate::github::GitHubClient;

const MAX_WEBHOOK_BODY_BYTES: usize = 1024 * 1024;

/// Return true if a `X-GitHub-Event` header warrants running `reconcile_once`.
pub fn is_relevant_event(event: &str) -> bool {
    matches!(
        event.trim().to_ascii_lowercase().as_str(),
        "pull_request" | "pull_request_review" | "check_suite" | "merge_group" | "push" | "ping"
    )
}

/// Minimal FIPS 180-4 SHA-256 implementation so webhook HMAC needs zero extra crypto crates.
pub fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64) * 8;
    let mut msg = Vec::with_capacity(data.len() + 72);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for block in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, chunk) in block.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*chunk);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        let next = [a, b, c, d, e, f, g, hh];
        for (hi, ni) in h.iter_mut().zip(next) {
            *hi = hi.wrapping_add(ni);
        }
    }

    let mut digest = [0u8; 32];
    for (out, word) in digest.as_chunks_mut::<4>().0.iter_mut().zip(h) {
        *out = word.to_be_bytes();
    }
    digest
}

/// RFC 2104 HMAC-SHA256.
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let kh = sha256(key);
        k_block[..32].copy_from_slice(&kh);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k_block[i];
        opad[i] ^= k_block[i];
    }

    let mut inner = Vec::with_capacity(64 + data.len());
    inner.extend_from_slice(&ipad);
    inner.extend_from_slice(data);
    let inner_hash = sha256(&inner);

    let mut outer = [0u8; 96];
    outer[..64].copy_from_slice(&opad);
    outer[64..].copy_from_slice(&inner_hash);
    sha256(&outer)
}

/// Constant-time verification of GitHub's `X-Hub-Signature-256: sha256=<hex>` header.
pub fn verify_github_signature(secret: &[u8], body: &[u8], header: &str) -> bool {
    let Some(hex_sig) = header.trim().strip_prefix("sha256=") else {
        return false;
    };
    if hex_sig.len() != 64 {
        return false;
    }
    let Some(provided) = decode_hex(hex_sig) else {
        return false;
    };
    let expected = hmac_sha256(secret, body);
    let mut diff = 0u8;
    for (a, b) in provided.iter().zip(expected.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

fn decode_hex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    for pair in bytes.as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}

/// Bind an HTTP/1.1 webhook listener on `listen_addr` that validates HMAC signatures and wakes a
/// single serialized reconciliation worker (coalescing bursts + running a periodic fallback poll).
pub fn bind_webhook_listener(listen_addr: &str) -> Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind(listen_addr)
        .with_context(|| format!("failed binding webhook listener on {listen_addr}"))?;
    let local_addr = listener.local_addr()?;
    listener.set_nonblocking(true)?;
    Ok((listener, local_addr))
}

pub fn serve_webhooks<C: GitHubClient + 'static>(
    listener: TcpListener,
    bridge: Arc<Bridge<C>>,
    secret: Option<Vec<u8>>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let fallback_interval = Duration::from_secs(bridge.config().fallback_poll_secs.max(1));
    let webhook_path = bridge.config().webhook_path.clone();
    serve_webhooks_inner(
        listener,
        webhook_path,
        fallback_interval,
        secret,
        stop,
        Box::new(move || bridge.reconcile_once().map(|_| ())),
    )
}

fn serve_webhooks_inner(
    listener: TcpListener,
    webhook_path: String,
    fallback_interval: Duration,
    secret: Option<Vec<u8>>,
    stop: Arc<AtomicBool>,
    reconcile: Box<dyn Fn() -> Result<()> + Send + 'static>,
) -> Result<()> {
    let wake = Arc::new((Mutex::new(true), Condvar::new()));
    let wake_worker = Arc::clone(&wake);
    let stop_worker = Arc::clone(&stop);

    let worker = std::thread::spawn(move || {
        let (lock, cv) = &*wake_worker;
        while !stop_worker.load(Ordering::Relaxed) {
            {
                let Ok(mut pending) = lock.lock() else {
                    break;
                };
                if !*pending {
                    let res = cv.wait_timeout(pending, fallback_interval);
                    pending = match res {
                        Ok((guard, _)) => guard,
                        Err(poisoned) => poisoned.into_inner().0,
                    };
                }
                *pending = false;
            }
            if stop_worker.load(Ordering::Relaxed) {
                break;
            }
            if let Err(err) = reconcile() {
                eprintln!("git-mq-github webhook reconcile error: {err:#}");
            }
        }
    });

    while !stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                let code = handle_http_request(stream, &webhook_path, secret.as_deref());
                if code == 200 {
                    let (lock, cv) = &*wake;
                    if let Ok(mut pending) = lock.lock() {
                        *pending = true;
                        cv.notify_one();
                    }
                }
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(15));
            }
            Err(_) => break,
        }
    }

    let (lock, cv) = &*wake;
    if let Ok(mut pending) = lock.lock() {
        *pending = true;
        cv.notify_all();
    }
    let _ = worker.join();
    Ok(())
}

fn handle_http_request(
    mut stream: TcpStream,
    expected_path: &str,
    secret: Option<&[u8]>,
) -> u16 {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));

    let mut raw = Vec::with_capacity(4096);
    let mut buf = [0u8; 4096];
    let mut header_end: Option<usize> = None;
    let mut content_len = 0usize;

    loop {
        if raw.len() > MAX_WEBHOOK_BODY_BYTES + 16 * 1024 {
            write_http_response(&mut stream, 413, "payload too large");
            return 413;
        }
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                raw.extend_from_slice(&buf[..n]);
                if header_end.is_none() {
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        content_len = parse_content_length(&raw[..pos]);
                        if content_len > MAX_WEBHOOK_BODY_BYTES {
                            write_http_response(&mut stream, 413, "payload too large");
                            return 413;
                        }
                    }
                }
                if let Some(end) = header_end {
                    if raw.len() >= end + content_len {
                        break;
                    }
                }
            }
            Err(_) => {
                write_http_response(&mut stream, 400, "read error");
                return 400;
            }
        }
    }

    let Some(end) = header_end else {
        write_http_response(&mut stream, 400, "malformed request");
        return 400;
    };
    let head = String::from_utf8_lossy(&raw[..end]);
    let mut lines = head.lines();
    let req_line = lines.next().unwrap_or("");
    let mut req_parts = req_line.split_whitespace();
    let method = req_parts.next().unwrap_or("");
    let path = req_parts.next().unwrap_or("");
    if method != "POST" || path != expected_path {
        write_http_response(&mut stream, 404, "not found");
        return 404;
    }

    let body = &raw[end..raw.len().min(end + content_len)];
    let mut event_header = None;
    let mut sig_header = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            if kl == "x-github-event" {
                event_header = Some(v.trim().to_string());
            } else if kl == "x-hub-signature-256" {
                sig_header = Some(v.trim().to_string());
            }
        }
    }

    if let Some(sec) = secret {
        let valid = sig_header
            .as_deref()
            .is_some_and(|sig| verify_github_signature(sec, body, sig));
        if !valid {
            write_http_response(&mut stream, 401, "invalid signature");
            return 401;
        }
    }

    if let Some(ev) = event_header.as_deref() {
        if !is_relevant_event(ev) {
            write_http_response(&mut stream, 202, "ignored event");
            return 202;
        }
    }

    write_http_response(&mut stream, 200, "queued reconcile");
    200
}

fn parse_content_length(header_bytes: &[u8]) -> usize {
    let head = String::from_utf8_lossy(header_bytes);
    for line in head.lines() {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                return v.trim().parse::<usize>().unwrap_or(0);
            }
        }
    }
    0
}

fn write_http_response(stream: &mut TcpStream, status: u16, msg: &str) {
    let reason = match status {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        413 => "Payload Too Large",
        _ => "Error",
    };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{msg}",
        msg.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.flush();
}
