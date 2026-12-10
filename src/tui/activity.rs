//! Pure-local live activity extraction for a worktree's `activity_log`.
//!
//! Supported formats (auto-detected from the tail of the file):
//! * generic JSONL `{ts, kind, text}` with kind `thought | step | done | blocked`
//! * `agy` `transcript.jsonl` (`step_index` + `type` records)
//! * plain text (last lines)

use serde::Serialize;
use serde_json::Value;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

pub const TAIL_BYTES: u64 = 16 * 1024;
const MAX_PROGRESS: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ActivityEvent {
    pub ts: Option<u64>,
    pub kind: String,
    pub text: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Activity {
    pub format: String,
    /// Latest event (thought or active step).
    pub now: Option<ActivityEvent>,
    /// Most recent completed steps, oldest first.
    pub progress: Vec<ActivityEvent>,
}

/// Read the last `TAIL_BYTES` of `path`, dropping a leading partial line.
pub fn read_tail(path: &Path) -> Option<String> {
    let mut f = File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    let start = len.saturating_sub(TAIL_BYTES);
    f.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf).ok()?;
    let mut text = String::from_utf8_lossy(&buf).into_owned();
    if start > 0 {
        if let Some(nl) = text.find('\n') {
            text = text[nl + 1..].to_string();
        }
    }
    Some(text)
}

pub fn load(path: &Path) -> Option<Activity> {
    read_tail(path).map(|t| parse(&t))
}

pub fn age_label(secs: u64) -> String {
    if secs < 60 {
        format!("{secs}s ago")
    } else if secs < 3600 {
        format!("{}m ago", secs / 60)
    } else {
        format!("{}h{:02}m ago", secs / 3600, (secs % 3600) / 60)
    }
}

fn trunc(s: &str, n: usize) -> String {
    let one: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if one.chars().count() <= n {
        one
    } else {
        let mut t: String = one.chars().take(n.saturating_sub(1)).collect();
        t.push('…');
        t
    }
}

/// RFC 3339 (`2026-12-10T21:44:25Z`, optional fraction / `±hh:mm`) or unix seconds -> unix secs.
pub fn parse_ts(v: &Value) -> Option<u64> {
    if let Some(n) = v.as_u64() {
        return Some(if n > 100_000_000_000 { n / 1000 } else { n });
    }
    let s = v.as_str()?;
    let b = s.as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[10] != b'T' {
        return s.parse::<u64>().ok();
    }
    let num = |a: usize, z: usize| s.get(a..z)?.parse::<i64>().ok();
    let (y, m, d) = (num(0, 4)?, num(5, 7)?, num(8, 10)?);
    let (hh, mm, ss) = (num(11, 13)?, num(14, 16)?, num(17, 19)?);
    // days from civil (Howard Hinnant)
    let y2 = if m <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let mut t = days * 86_400 + hh * 3600 + mm * 60 + ss;
    let rest = &s[19..];
    let rest = rest.trim_start_matches(|c: char| c == '.' || c.is_ascii_digit());
    if let Some(sign @ ('+' | '-')) = rest.chars().next() {
        let oh: i64 = rest.get(1..3)?.parse().ok()?;
        let om: i64 = rest.get(4..6).and_then(|x| x.parse().ok()).unwrap_or(0);
        let off = oh * 3600 + om * 60;
        t -= if sign == '+' { off } else { -off };
    }
    u64::try_from(t).ok()
}

fn tool_summary(tc: &Value) -> Option<String> {
    let name = tc.get("name")?.as_str()?;
    let args = match tc.get("args") {
        Some(Value::String(s)) => serde_json::from_str::<Value>(s).unwrap_or(Value::Null),
        Some(v) => v.clone(),
        None => Value::Null,
    };
    let pick = |k: &str| args.get(k).and_then(|v| v.as_str()).map(str::to_string);
    let detail = pick("toolSummary")
        .or_else(|| pick("Description"))
        .or_else(|| pick("Path").map(|p| p.rsplit('/').next().unwrap_or(&p).to_string()))
        .or_else(|| pick("CommandLine"))
        .or_else(|| pick("query"))
        .or_else(|| pick("text"))
        .unwrap_or_default();
    Some(if detail.is_empty() {
        name.to_string()
    } else {
        format!("{name}: {}", trunc(&detail, 120))
    })
}

fn agy_events(rec: &Value, out: &mut Vec<ActivityEvent>) {
    if rec.get("type").and_then(|v| v.as_str()) != Some("PLANNER_RESPONSE") {
        return;
    }
    let ts = rec.get("created_at").and_then(parse_ts);
    if let Some(t) = rec.get("thinking").and_then(|v| v.as_str()).filter(|t| !t.trim().is_empty()) {
        out.push(ActivityEvent { ts, kind: "thought".into(), text: trunc(t, 200) });
    }
    let calls = match rec.get("tool_calls") {
        Some(Value::String(s)) => serde_json::from_str::<Value>(s).ok(),
        Some(v) => Some(v.clone()),
        None => None,
    };
    if let Some(Value::Array(calls)) = calls {
        for tc in &calls {
            if let Some(text) = tool_summary(tc) {
                out.push(ActivityEvent { ts, kind: "step".into(), text });
            }
        }
    } else if let Some(r) = rec.get("response").or_else(|| rec.get("content")).and_then(|v| v.as_str()) {
        if !r.trim().is_empty() {
            out.push(ActivityEvent { ts, kind: "thought".into(), text: trunc(r, 200) });
        }
    }
}

pub fn parse(text: &str) -> Activity {
    let mut events: Vec<ActivityEvent> = Vec::new();
    let mut format = "";
    let mut json_lines = 0usize;
    let mut plain: Vec<&str> = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        match serde_json::from_str::<Value>(line) {
            Ok(rec) if rec.is_object() => {
                json_lines += 1;
                if rec.get("step_index").is_some() && rec.get("type").is_some() {
                    format = "agy";
                    agy_events(&rec, &mut events);
                } else if let (Some(kind), Some(txt)) = (
                    rec.get("kind").and_then(|v| v.as_str()),
                    rec.get("text").and_then(|v| v.as_str()),
                ) {
                    if format.is_empty() {
                        format = "jsonl";
                    }
                    events.push(ActivityEvent {
                        ts: rec.get("ts").and_then(parse_ts),
                        kind: kind.to_string(),
                        text: trunc(txt, 200),
                    });
                }
            }
            _ => plain.push(line),
        }
    }
    if json_lines == 0 || (events.is_empty() && !plain.is_empty()) {
        let tail: Vec<&str> = plain.iter().rev().take(MAX_PROGRESS + 1).rev().copied().collect();
        let mut evs: Vec<ActivityEvent> = tail
            .iter()
            .map(|l| ActivityEvent { ts: None, kind: "text".into(), text: trunc(l, 200) })
            .collect();
        let now = evs.pop();
        return Activity { format: "text".into(), now, progress: evs };
    }
    let now = events.last().cloned();
    let upto = events.len().saturating_sub(1);
    let progress: Vec<ActivityEvent> = {
        let done: Vec<&ActivityEvent> = events[..upto]
            .iter()
            .filter(|e| matches!(e.kind.as_str(), "step" | "done" | "blocked"))
            .collect();
        let skip = done.len().saturating_sub(MAX_PROGRESS);
        done.into_iter().skip(skip).cloned().collect()
    };
    Activity { format: format.to_string(), now, progress }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rfc3339_and_unix_timestamps() {
        assert_eq!(parse_ts(&serde_json::json!("1970-01-02T00:00:00Z")), Some(86_400));
        assert_eq!(parse_ts(&serde_json::json!("2026-12-10T21:44:25Z")), Some(1_796_939_065));
        assert_eq!(parse_ts(&serde_json::json!("1970-01-01T01:00:00+01:00")), Some(0));
        assert_eq!(parse_ts(&serde_json::json!(1_796_939_065u64)), Some(1_796_939_065));
    }

    #[test]
    fn generic_jsonl_now_and_progress() {
        let log = [
            r#"{"ts":10,"kind":"step","text":"read spec"}"#,
            r#"{"ts":20,"kind":"done","text":"wrote tests"}"#,
            r#"{"ts":30,"kind":"blocked","text":"waiting on RBE"}"#,
            r#"{"ts":40,"kind":"thought","text":"retry with --fast"}"#,
        ]
        .join("\n");
        let a = parse(&log);
        assert_eq!(a.format, "jsonl");
        assert_eq!(a.now.as_ref().unwrap().text, "retry with --fast");
        assert_eq!(a.now.as_ref().unwrap().ts, Some(40));
        assert_eq!(a.progress.len(), 3);
        assert_eq!(a.progress[2].kind, "blocked");
    }

    #[test]
    fn agy_transcript_thinking_and_tool_calls() {
        let log = [
            r#"{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","created_at":"2026-12-10T21:44:25Z","content":"hi"}"#,
            r#"{"step_index":3,"type":"PLANNER_RESPONSE","created_at":"2026-12-10T21:44:30Z","thinking":"Inspect repo state first","tool_calls":[{"name":"run_command","args":{"CommandLine":"git status","toolSummary":"Git status check"}}]}"#,
            r#"{"step_index":4,"type":"GENERIC","created_at":"2026-12-10T21:44:31Z","content":"Command exited with code 0."}"#,
            r#"{"step_index":5,"type":"PLANNER_RESPONSE","created_at":"2026-12-10T21:44:40Z","thinking":"Now edit the file","tool_calls":"[{\"name\":\"edit_file\",\"args\":{\"Path\":\"/a/b/main.rs\"}}]"}"#,
        ]
        .join("\n");
        let a = parse(&log);
        assert_eq!(a.format, "agy");
        let now = a.now.unwrap();
        assert_eq!(now.kind, "step");
        assert_eq!(now.text, "edit_file: main.rs");
        assert!(a.progress.iter().any(|e| e.text == "run_command: Git status check"));
    }

    #[test]
    fn plain_text_fallback_and_tail_drops_partial_first_line() {
        let a = parse("compiling\nlinking\nrunning tests");
        assert_eq!(a.format, "text");
        assert_eq!(a.now.unwrap().text, "running tests");
        assert_eq!(a.progress.len(), 2);

        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("log.jsonl");
        let mut body = String::new();
        for i in 0..2000 {
            body.push_str(&format!("{{\"ts\":{i},\"kind\":\"step\",\"text\":\"step number {i} padding padding\"}}\n"));
        }
        std::fs::write(&p, &body).unwrap();
        let act = load(&p).unwrap();
        assert_eq!(act.format, "jsonl");
        assert_eq!(act.now.unwrap().ts, Some(1999));
    }

    #[test]
    fn age_labels() {
        assert_eq!(age_label(12), "12s ago");
        assert_eq!(age_label(185), "3m ago");
        assert_eq!(age_label(3900), "1h05m ago");
    }
}
