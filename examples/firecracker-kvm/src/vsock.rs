use anyhow::{bail, Context, Result};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};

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
