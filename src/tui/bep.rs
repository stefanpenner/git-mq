//! Live Bazel Build Event Protocol (BEP) NDJSON parser for `git mq ui`.
//! Tails `.git/mq/logs/batch-<N>-verify.summary.json` (falling back to `.log` when absent).

use serde_json::Value;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::engine::lock::MqPaths;

const MAX_READ_BYTES: u64 = 512 * 1024;
const MAX_TESTS: usize = 16;
const MAX_ERRORS: usize = 8;

#[derive(Debug, Clone, PartialEq)]
pub struct BepTestEvent {
    pub label: String,
    pub passed: bool,
    pub cached: bool,
    pub duration_s: Option<f64>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct BepSnapshot {
    pub phase: String,
    pub targets_total: usize,
    pub completed: usize,
    pub passed: usize,
    pub failed: usize,
    pub cached: usize,
    pub tests: Vec<BepTestEvent>,
    pub errors: Vec<String>,
    pub summary_path: PathBuf,
}

impl BepSnapshot {
    pub fn progress_ratio(&self) -> f64 {
        if self.phase == "Finished" {
            return 1.0;
        }
        if self.targets_total == 0 {
            return 0.0;
        }
        (self.completed as f64 / self.targets_total as f64).clamp(0.0, 1.0)
    }

    /// Crisp 1-line summary for the bottom inspector.
    pub fn summary_line(&self) -> String {
        let phase = if self.phase.is_empty() { "Starting" } else { &self.phase };
        let counts = if self.targets_total > 0 {
            format!(
                "{phase} {}/{} ({} pass, {} fail{})",
                self.completed,
                self.targets_total,
                self.passed,
                self.failed,
                if self.cached > 0 {
                    format!(", {} cached", self.cached)
                } else {
                    String::new()
                }
            )
        } else {
            format!("{phase} ({} pass, {} fail)", self.passed, self.failed)
        };
        if let Some(last) = self.tests.last() {
            let sym = if last.passed { "✓" } else { "✗" };
            let dur = last
                .duration_s
                .map(|s| format!(" ({s:.1}s)"))
                .unwrap_or_default();
            format!("{counts} · {sym} {}{dur}", last.label)
        } else if let Some(err) = self.errors.last() {
            format!("{counts} · ✗ {err}")
        } else {
            counts
        }
    }
}

fn push_capped<T>(v: &mut Vec<T>, item: T, cap: usize) {
    if v.len() >= cap {
        v.remove(0);
    }
    v.push(item);
}

fn phase_rank(p: &str) -> u8 {
    match p {
        "Loading" => 1,
        "Analyzing" => 2,
        "Building" => 3,
        "Testing" => 4,
        "Finished" => 5,
        _ => 0,
    }
}

fn advance_phase(cur: &mut String, next: &str) {
    if phase_rank(next) >= phase_rank(cur) {
        *cur = next.to_string();
    }
}

pub fn parse_bep_ndjson(raw: &str) -> BepSnapshot {
    let mut snap = BepSnapshot {
        phase: "Loading".into(),
        ..Default::default()
    };
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || !trimmed.starts_with('{') {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if v.get("started").is_some() {
            advance_phase(&mut snap.phase, "Loading");
        }
        if v.get("expanded").is_some() || v.get("patternExpanded").is_some() {
            advance_phase(&mut snap.phase, "Analyzing");
        }
        if v.get("configured").is_some() {
            snap.targets_total += 1;
            advance_phase(&mut snap.phase, "Analyzing");
        }
        if let Some(comp) = v.get("completed") {
            snap.completed += 1;
            advance_phase(&mut snap.phase, "Building");
            if comp.get("success").and_then(Value::as_bool) == Some(false) {
                if let Some(lbl) = v
                    .get("id")
                    .and_then(|i| i.get("targetCompleted"))
                    .and_then(|t| t.get("label"))
                    .and_then(Value::as_str)
                {
                    push_capped(&mut snap.errors, format!("build failed: {lbl}"), MAX_ERRORS);
                }
            }
        }
        if let Some(tr) = v.get("testResult") {
            advance_phase(&mut snap.phase, "Testing");
            let label = v
                .get("id")
                .and_then(|i| i.get("testResult"))
                .and_then(|t| t.get("label"))
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_string();
            let status = tr.get("status").and_then(Value::as_str).unwrap_or("");
            let passed = status == "PASSED";
            let cached = tr.get("cachedLocally").and_then(Value::as_bool).unwrap_or(false)
                || tr
                    .get("executionInfo")
                    .and_then(|e| e.get("cachedRemotely"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
            let duration_s = tr
                .get("testAttemptDurationMillis")
                .and_then(|d| d.as_f64().or_else(|| d.as_str().and_then(|s| s.parse().ok())))
                .map(|ms| ms / 1000.0);
            if passed {
                snap.passed += 1;
            } else {
                snap.failed += 1;
            }
            if cached {
                snap.cached += 1;
            }
            push_capped(
                &mut snap.tests,
                BepTestEvent {
                    label,
                    passed,
                    cached,
                    duration_s,
                },
                MAX_TESTS,
            );
        }
        if let Some(prog) = v.get("progress") {
            if let Some(stderr) = prog.get("stderr").and_then(Value::as_str) {
                for l in stderr.lines() {
                    let lt = l.trim();
                    if lt.starts_with("ERROR:") || lt.starts_with("FAIL:") {
                        let clipped: String = lt.chars().take(120).collect();
                        push_capped(&mut snap.errors, clipped, MAX_ERRORS);
                    }
                }
            }
        }
        if v.get("finished").is_some() {
            advance_phase(&mut snap.phase, "Finished");
        }
    }
    snap
}

pub fn load_bep_file(path: &Path) -> Option<BepSnapshot> {
    let mut f = File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    let start = len.saturating_sub(MAX_READ_BYTES);
    f.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf).ok()?;
    let mut text = String::from_utf8_lossy(&buf).into_owned();
    if start > 0 {
        if let Some(nl) = text.find('\n') {
            text = text[nl + 1..].to_string();
        }
    }
    let mut snap = parse_bep_ndjson(&text);
    snap.summary_path = path.to_path_buf();
    Some(snap)
}

pub fn load_batch_bep(paths: &MqPaths, batch_number: u64) -> Option<BepSnapshot> {
    let p = paths
        .logs_dir
        .join(format!("batch-{batch_number}-verify.summary.json"));
    load_bep_file(&p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_live_bep_ndjson_phases_counts_tests_and_errors() {
        let ndjson = [
            r#"{"started":{"uuid":"1"}}"#,
            r#"{"id":{"pattern":{}},"expanded":{}}"#,
            r#"{"id":{"targetConfigured":{"label":"//a:t1"}},"configured":{}}"#,
            r#"{"id":{"targetConfigured":{"label":"//a:t2"}},"configured":{}}"#,
            r#"{"id":{"targetCompleted":{"label":"//a:t1"}},"completed":{"success":true}}"#,
            r#"{"id":{"testResult":{"label":"//a:t1"}},"testResult":{"status":"PASSED","testAttemptDurationMillis":"1200","cachedLocally":true}}"#,
            r#"{"id":{"testResult":{"label":"//a:t2"}},"testResult":{"status":"FAILED","testAttemptDurationMillis":"3500"}}"#,
            r#"{"progress":{"stderr":"INFO: ok\nERROR: //a:t2 failed\n"}}"#,
            r#"{"finished":{"overallSuccess":false}}"#,
        ]
        .join("\n");

        let snap = parse_bep_ndjson(&ndjson);
        assert_eq!(snap.phase, "Finished");
        assert_eq!(snap.targets_total, 2);
        assert_eq!(snap.completed, 1);
        assert_eq!(snap.passed, 1);
        assert_eq!(snap.failed, 1);
        assert_eq!(snap.cached, 1);
        assert_eq!(snap.tests.len(), 2);
        assert_eq!(snap.tests[0].label, "//a:t1");
        assert!(snap.tests[0].passed && snap.tests[0].cached);
        assert_eq!(snap.tests[1].label, "//a:t2");
        assert!(!snap.tests[1].passed);
        assert_eq!(snap.errors, vec!["ERROR: //a:t2 failed"]);
        let line = snap.summary_line();
        assert!(line.contains("Finished 1/2 (1 pass, 1 fail, 1 cached)"), "{line}");
        assert!(line.contains("✗ //a:t2 (3.5s)"), "{line}");
    }
}
