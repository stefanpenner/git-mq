use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

use crate::core::state::QueueItem;
use crate::engine::lock::MqPaths;
use crate::engine::store::load_failures;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverlayMode {
    None,
    BisectTree,
    LiveLog,
    FailureJson,
    DiffPreview,
    Activity,
    Decisions,
}

/// Read the last `max_lines` lines of the live gate output log.
pub fn read_tail_log(log_path: &Path, max_lines: usize) -> String {
    let Ok(raw) = fs::read_to_string(log_path) else {
        return "No live verify log yet.".into();
    };
    let lines: Vec<&str> = raw.lines().collect();
    let start = lines.len().saturating_sub(max_lines);
    lines[start..].join("\n")
}

/// Read the `<=2 KB` `failure.json` card for the selected item (or latest failure).
pub fn read_failure_card(paths: &MqPaths, selected: Option<&QueueItem>) -> String {
    if let Some(it) = selected {
        let p = paths.failure_path(&it.id);
        if let Ok(raw) = fs::read_to_string(&p) {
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
