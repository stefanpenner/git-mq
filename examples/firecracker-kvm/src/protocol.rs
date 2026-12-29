use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};

pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
const AC_UPDATE_NEEDLE: &[u8] = b"ActionCache/UpdateActionResult";
pub const AC_UPDATE_NEEDLE_LEN: usize = AC_UPDATE_NEEDLE.len();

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

/// Write one length-prefixed payload (`4-byte BE length + payload`).
fn write_framed_bytes(w: &mut dyn Write, payload: &[u8]) -> Result<()> {
    if payload.len() > MAX_FRAME_BYTES {
        bail!(
            "vsock payload size {} exceeds {} byte limit",
            payload.len(),
            MAX_FRAME_BYTES
        );
    }
    let len_be = (payload.len() as u32).to_be_bytes();
    w.write_all(&len_be)?;
    w.write_all(payload)?;
    w.flush()?;
    Ok(())
}

/// Write one length-prefixed JSON frame (`4-byte BE length + payload`).
pub fn write_framed_json<W: Write, T: Serialize>(w: &mut W, value: &T) -> Result<()> {
    let payload = serde_json::to_vec(value)?;
    write_framed_bytes(w, &payload)
}

/// Read one length-prefixed payload (`4-byte BE length + payload`), bounded by `MAX_FRAME_BYTES`.
fn read_framed_bytes(r: &mut dyn Read) -> Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_BYTES {
        bail!("invalid vsock frame length {len}");
    }
    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload)?;
    Ok(payload)
}

/// Read one length-prefixed JSON frame (`4-byte BE length + payload`), bounded by `MAX_FRAME_BYTES`.
pub fn read_framed_json<R: Read, T: for<'de> Deserialize<'de>>(r: &mut R) -> Result<T> {
    let payload = read_framed_bytes(r)?;
    Ok(serde_json::from_slice(&payload)?)
}
