use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::core::state::{ActiveBatch, QueueItem};
use crate::engine::lock::MqPaths;
use crate::engine::store::load_failures;

const LIVE_LOG_TAIL_BYTES: usize = 16 * 1024;
const LIVE_LOG_TAIL_LINES: usize = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverlayMode {
    None,
    BisectTree,
    LiveLog,
    FailureJson,
    DiffPreview,
    LiveBep,
    Timeline,
    Activity,
    Decisions,
    StackDag,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveVerifyStatus {
    pub batch_number: Option<u64>,
    pub gate_name: Option<String>,
    pub target_count: Option<usize>,
    pub status_line: Option<String>,
    pub tail_lines: Vec<String>,
    pub log_path: Option<PathBuf>,
}

/// Strip ANSI CSI/OSC escape sequences and collapse `\r`-overwritten terminal progress lines.
pub fn strip_ansi_and_cr(raw: &str) -> String {
    let mut cleaned = String::with_capacity(raw.len());
    for raw_line in raw.split('\n') {
        let mut no_ansi = String::with_capacity(raw_line.len());
        let bytes = raw_line.as_bytes();
        let mut i = 0usize;
        while i < bytes.len() {
            if bytes[i] == 0x1B && i + 1 < bytes.len() && bytes[i + 1] == b'[' {
                i += 2;
                while i < bytes.len() && !(0x40..=0x7E).contains(&bytes[i]) {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
            } else {
                let ch = raw_line[i..].chars().next().unwrap_or(' ');
                no_ansi.push(ch);
                i += ch.len_utf8();
            }
        }
        // Keep the last non-empty `\r`-delimited segment (Bazel/cargo overwrite progress lines).
        let final_seg = no_ansi
            .split('\r')
            .rev()
            .find(|seg| !seg.trim().is_empty())
            .unwrap_or("");
        cleaned.push_str(final_seg.trim_end());
        cleaned.push('\n');
    }
    cleaned
}

fn read_tail_bytes(path: &Path, max_bytes: usize) -> Option<String> {
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = len.saturating_sub(max_bytes as u64);
    if start > 0 {
        file.seek(SeekFrom::Start(start)).ok()?;
    }
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).ok()?;
    let s = String::from_utf8_lossy(&buf);
    // If we seeked mid-line, drop the partial first line.
    if start > 0 {
        if let Some(pos) = s.find('\n') {
            return Some(s[pos + 1..].to_string());
        }
    }
    Some(s.into_owned())
}

/// Extract the latest meaningful 1-line progress summary from cleaned gate log output.
pub fn extract_meaningful_status_line(cleaned: &str) -> Option<String> {
    let is_high_signal = |l: &str| {
        l.starts_with('[')
            || l.starts_with("Analyzing:")
            || l.starts_with("INFO:")
            || l.starts_with("ERROR:")
            || l.starts_with("FAIL:")
            || l.contains("UNAVAILABLE:")
            || l.contains("PASSED")
            || l.contains("FAILED")
    };
    let is_noise = |l: &str| {
        l.is_empty()
            || l.chars().all(|c| c == '-' || c == '=' || c == ' ')
            || l == "Loading:"
    };
    let mut fallback: Option<&str> = None;
    for raw in cleaned.lines().rev() {
        let trimmed = raw.trim();
        if is_noise(trimmed) {
            continue;
        }
        if fallback.is_none() {
            fallback = Some(trimmed);
        }
        if is_high_signal(trimmed) {
            return Some(trimmed.to_string());
        }
    }
    fallback.map(|s| s.to_string())
}

fn safe_gate_filename(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect()
}

/// Load live verification progress from `.git/mq/logs/batch-<N>-<gate>.log` (last 16 KiB)
/// and `batch-<N>-verify-targets.txt` if present.
pub fn load_live_verify_status(
    paths: &MqPaths,
    active_batch: Option<&ActiveBatch>,
) -> LiveVerifyStatus {
    let mut out = LiveVerifyStatus::default();
    let mut candidate_log: Option<PathBuf> = None;
    if let Some(batch) = active_batch {
        out.batch_number = Some(batch.batch_number);
        let gate_name = batch.current_gate.clone().or_else(|| {
            batch.gates.iter().find(|g| g.status == "running")
                .or_else(|| batch.gates.last()).map(|g| g.name.clone())
        });
        out.gate_name = gate_name.clone();
        if let Some(ref g) = gate_name {
            let p = paths
                .logs_dir
                .join(format!("batch-{}-{}.log", batch.batch_number, safe_gate_filename(g)));
            if p.is_file() {
                candidate_log = Some(p);
            }
        }
        let targets_path = paths
            .logs_dir
            .join(format!("batch-{}-verify-targets.txt", batch.batch_number));
        if let Ok(raw_targets) = fs::read_to_string(&targets_path) {
            let count = raw_targets.lines().filter(|l| !l.trim().is_empty()).count();
            if count > 0 {
                out.target_count = Some(count);
            }
        }
    }
    let log_path = match (candidate_log, active_batch) {
        (Some(log), _) => log,
        (None, Some(_)) => return out,
        (None, None) => paths.current_log.clone(),
    };
    if let Some(raw_tail) = read_tail_bytes(&log_path, LIVE_LOG_TAIL_BYTES) {
        let cleaned = strip_ansi_and_cr(&raw_tail);
        out.status_line = extract_meaningful_status_line(&cleaned);
        let all_lines: Vec<String> = cleaned
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| l.to_string())
            .collect();
        let start = all_lines.len().saturating_sub(LIVE_LOG_TAIL_LINES);
        out.tail_lines = all_lines[start..].to_vec();
        out.log_path = Some(log_path);
    }
    out
}

/// Read the last `max_lines` lines of the live gate output log.
pub fn read_tail_log(log_path: &Path, max_lines: usize) -> String {
    let Some(raw) = read_tail_bytes(log_path, LIVE_LOG_TAIL_BYTES) else {
        return "No live verify log yet.".into();
    };
    let cleaned = strip_ansi_and_cr(&raw);
    let lines: Vec<&str> = cleaned.lines().filter(|l| !l.trim().is_empty()).collect();
    let start = lines.len().saturating_sub(max_lines);
    lines[start..].join("\n")
}

/// Read the `<=2 KB` failure card for the selected item (or latest failure) from `ledger.log`.
pub fn read_failure_card(paths: &MqPaths, selected: Option<&QueueItem>) -> String {
    if let Some(it) = selected {
        if let Some(raw) = crate::engine::ledger_io::load_failure_card_json(paths, &it.id) {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) {
                return serde_json::to_string_pretty(&val).unwrap_or(raw);
            }
            return raw;
        }
    }
    if let Ok(list) = load_failures(paths) {
        if let Some(latest) = list.first() {
            return serde_json::to_string_pretty(latest).unwrap_or_default();
        }
    }
    "No failure card available.".into()
}

/// Copy text to the host clipboard (`pbcopy` on macOS, `xclip`/`wl-copy` on Linux).
pub fn copy_to_clipboard(text: &str) -> bool {
    let candidates: &[(&str, &[&str])] = if cfg!(target_os = "macos") {
        &[("pbcopy", &[])]
    } else {
        &[
            ("wl-copy", &[]),
            ("xclip", &["-selection", "clipboard"]),
            ("xsel", &["--clipboard", "--input"]),
        ]
    };

    for (bin, args) in candidates {
        if let Ok(mut child) = Command::new(bin)
            .args(*args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            if let Some(mut stdin) = child.stdin.take() {
                if stdin.write_all(text.as_bytes()).is_ok() {
                    drop(stdin);
                    if child.wait().map(|s| s.success()).unwrap_or(false) {
                        return true;
                    }
                }
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::state::GateProgress;
    use tempfile::tempdir;

    #[test]
    fn strip_ansi_and_cr_cleans_bazel_progress() {
        let raw = "\x1b[32mLoading:\x1b[0m\r\x1b[1m[42 / 113] Testing //crates/starlift-ui:starlift_ui_test\x1b[0m\n";
        let cleaned = strip_ansi_and_cr(raw);
        assert_eq!(
            cleaned.trim(),
            "[42 / 113] Testing //crates/starlift-ui:starlift_ui_test"
        );
    }

    #[test]
    fn extract_meaningful_status_line_picks_latest_bazel_or_error() {
        let log = "Loading:\nAnalyzing: 113 targets\n[42 / 113] Testing //crates/foo:bar\n---\n";
        assert_eq!(
            extract_meaningful_status_line(log).as_deref(),
            Some("[42 / 113] Testing //crates/foo:bar")
        );
        let err_log = "[10 / 20] Compiling\nERROR: //crates/foo:bar failed\n";
        assert_eq!(
            extract_meaningful_status_line(err_log).as_deref(),
            Some("ERROR: //crates/foo:bar failed")
        );
    }

    #[test]
    fn load_live_verify_status_reads_batch_log_and_targets() {
        let dir = tempdir().unwrap();
        let paths = MqPaths::from_common_dir(dir.path());
        fs::create_dir_all(&paths.logs_dir).unwrap();
        fs::write(
            paths.logs_dir.join("batch-7-verify.log"),
            "\x1b[32m[12 / 25] Testing //crates/starlift-certify:starlift_certify_test\x1b[0m\n",
        )
        .unwrap();
        fs::write(
            paths.logs_dir.join("batch-7-verify-targets.txt"),
            "//a:t1\n//b:t2\n//c:t3\n",
        )
        .unwrap();
        let batch = ActiveBatch {
            batch_number: 7,
            base_sha: "abc12345".into(),
            items: vec!["feat-a".into()],
            started_at: 100,
            current_gate: Some("verify".into()),
            gates: vec![GateProgress {
                name: "verify".into(),
                status: "running".into(),
                elapsed_secs: 5,
            }],
            bisect_tree: None,
            fast_lane_overtakes: 0,
        };
        let st = load_live_verify_status(&paths, Some(&batch));
        assert_eq!(st.batch_number, Some(7));
        assert_eq!(st.gate_name.as_deref(), Some("verify"));
        assert_eq!(st.target_count, Some(3));
        assert_eq!(
            st.status_line.as_deref(),
            Some("[12 / 25] Testing //crates/starlift-certify:starlift_certify_test")
        );
        assert_eq!(st.tail_lines.len(), 1);
    }
}
