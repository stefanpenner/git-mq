//! OTel-explorer-style Waterfall Timeline parser for `git mq ui`.
//! Lazily parses Bazel's `.git/mq/logs/batch-<N>-verify-profile.gz` (Chrome Trace JSON) or
//! falls back to `batch-<N>-verify.summary.json` (BEP NDJSON) with zero extra instrumentation.

use serde_json::Value;
use std::path::Path;
use std::process::Command;

use crate::engine::lock::MqPaths;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanKind {
    Compile,
    QueueWait,
    TestPass,
    TestFail,
    Analysis,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TimelineSpan {
    pub label: String,
    pub kind: SpanKind,
    pub start_s: f64,
    pub dur_s: f64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Timeline {
    pub batch_number: u64,
    pub total_s: f64,
    pub source: String,
    pub spans: Vec<TimelineSpan>,
}

fn classify_trace_span(cat: &str, name: &str) -> Option<SpanKind> {
    if cat == "Remote execution queuing time" || cat == "Remote execution upload time" {
        return Some(SpanKind::QueueWait);
    }
    if cat == "action processing" {
        if name.starts_with("Testing ") {
            return Some(SpanKind::TestPass);
        }
        if name.contains("Compiling") || name.contains("Lifting") || name.contains("Linking") {
            return Some(SpanKind::Compile);
        }
        return Some(SpanKind::Analysis);
    }
    None
}

fn short_label(name: &str) -> String {
    let s = name
        .strip_prefix("action '")
        .and_then(|x| x.strip_suffix('\''))
        .unwrap_or(name);
    let s = s
        .strip_prefix("Compiling Rust ")
        .or_else(|| s.strip_prefix("Testing "))
        .unwrap_or(s);
    if s.chars().count() <= 42 {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(41).collect();
        out.push('…');
        out
    }
}

/// Parse Bazel Chrome Trace JSON (`{traceEvents:[{name, cat, ts, dur}]}`) into normalized spans.
pub fn parse_chrome_trace(raw: &str, batch_number: u64) -> Option<Timeline> {
    let doc: Value = serde_json::from_str(raw).ok()?;
    let evs = doc.get("traceEvents")?.as_array()?;

    let mut min_ts = f64::INFINITY;
    let mut raw_spans: Vec<(String, SpanKind, f64, f64)> = Vec::new();
    for e in evs {
        let dur_us = e.get("dur").and_then(Value::as_f64).unwrap_or(0.0);
        if dur_us < 200_000.0 {
            continue;
        }
        let ts_us = e.get("ts").and_then(Value::as_f64).unwrap_or(0.0);
        let cat = e.get("cat").and_then(Value::as_str).unwrap_or("");
        let name = e.get("name").and_then(Value::as_str).unwrap_or("");
        let Some(kind) = classify_trace_span(cat, name) else {
            continue;
        };
        if ts_us < min_ts {
            min_ts = ts_us;
        }
        raw_spans.push((short_label(name), kind, ts_us, dur_us));
    }
    if raw_spans.is_empty() {
        return None;
    }

    let mut total_s = 0.0f64;
    let mut spans: Vec<TimelineSpan> = raw_spans
        .into_iter()
        .map(|(label, kind, ts_us, dur_us)| {
            let start_s = ((ts_us - min_ts) / 1e6).max(0.0);
            let dur_s = dur_us / 1e6;
            total_s = total_s.max(start_s + dur_s);
            TimelineSpan {
                label,
                kind,
                start_s,
                dur_s,
            }
        })
        .collect();
    // Keep top 40 spans by duration so huge traces stay crisp and instant.
    spans.sort_by(|a, b| b.dur_s.partial_cmp(&a.dur_s).unwrap_or(std::cmp::Ordering::Equal));
    spans.truncate(40);

    Some(Timeline {
        batch_number,
        total_s: total_s.max(0.1),
        source: "chrome-trace.gz".into(),
        spans,
    })
}

/// Derive waterfall spans from live/completed BEP NDJSON when no `.profile.gz` exists yet.
pub fn parse_bep_timeline(ndjson: &str, batch_number: u64) -> Option<Timeline> {
    let mut t0_ms: Option<f64> = None;
    let mut spans: Vec<TimelineSpan> = Vec::new();
    let mut total_s = 0.0f64;

    for line in ndjson.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if let Some(st) = v.get("started") {
            if let Some(ms) = st
                .get("startTimeMillis")
                .and_then(|x| x.as_f64().or_else(|| x.as_str().and_then(|s| s.parse().ok())))
            {
                t0_ms = Some(ms);
            }
        }
        if let Some(tr) = v.get("testResult") {
            let label = v
                .get("id")
                .and_then(|i| i.get("testResult"))
                .and_then(|t| t.get("label"))
                .and_then(Value::as_str)
                .unwrap_or("?");
            let passed = tr.get("status").and_then(Value::as_str) == Some("PASSED");
            let start_ms = tr
                .get("testAttemptStartMillisEpoch")
                .and_then(|x| x.as_f64().or_else(|| x.as_str().and_then(|s| s.parse().ok())))
                .unwrap_or(t0_ms.unwrap_or(0.0));
            let dur_ms = tr
                .get("testAttemptDurationMillis")
                .and_then(|x| x.as_f64().or_else(|| x.as_str().and_then(|s| s.parse().ok())))
                .unwrap_or(100.0);
            let base = *t0_ms.get_or_insert(start_ms);
            let start_s = ((start_ms - base) / 1000.0).max(0.0);
            let dur_s = (dur_ms / 1000.0).max(0.05);
            total_s = total_s.max(start_s + dur_s);
            spans.push(TimelineSpan {
                label: short_label(label),
                kind: if passed { SpanKind::TestPass } else { SpanKind::TestFail },
                start_s,
                dur_s,
            });
        }
    }
    if spans.is_empty() {
        return None;
    }
    Some(Timeline {
        batch_number,
        total_s: total_s.max(0.1),
        source: "bep.summary.json".into(),
        spans,
    })
}

fn gunzip_to_string(path: &Path) -> Option<String> {
    let out = Command::new("gzip").args(["-dc"]).arg(path).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Lazily load a batch's waterfall timeline (called ONLY when the user opens the Timeline tab).
pub fn load_batch_timeline(paths: &MqPaths, batch_number: u64) -> Option<Timeline> {
    let prof = paths
        .logs_dir
        .join(format!("batch-{batch_number}-verify-profile.gz"));
    if prof.exists() {
        if let Some(raw) = gunzip_to_string(&prof) {
            if let Some(tl) = parse_chrome_trace(&raw, batch_number) {
                return Some(tl);
            }
        }
    }
    let bep = paths
        .logs_dir
        .join(format!("batch-{batch_number}-verify.summary.json"));
    if bep.exists() {
        if let Ok(raw) = std::fs::read_to_string(&bep) {
            return parse_bep_timeline(&raw, batch_number);
        }
    }
    None
}

/// Convert a `Timeline` into standard OTLP `resourceSpans` JSON suitable for `otel-explorer`.
pub fn to_otlp_json(tl: &Timeline) -> String {
    let trace_id = format!("{:032x}", tl.batch_number.max(1));
    let root_span_id = format!("{:016x}", 1u64);
    let base_ns: u128 = 1_700_000_000_000_000_000;
    let total_ns = (tl.total_s * 1e9) as u128;

    let mut spans_json = vec![serde_json::json!({
        "traceId": trace_id,
        "spanId": root_span_id,
        "name": format!("git-mq batch #{}", tl.batch_number),
        "kind": 1,
        "startTimeUnixNano": base_ns.to_string(),
        "endTimeUnixNano": (base_ns + total_ns).to_string(),
        "attributes": [
            {"key": "git_mq.batch", "value": {"intValue": tl.batch_number.to_string()}},
            {"key": "git_mq.source", "value": {"stringValue": tl.source}},
        ],
        "status": {"code": 1}
    })];

    for (idx, sp) in tl.spans.iter().enumerate() {
        let s_ns = base_ns + (sp.start_s * 1e9) as u128;
        let e_ns = s_ns + (sp.dur_s * 1e9) as u128;
        let (kind_str, status_code) = match sp.kind {
            SpanKind::Compile => ("compile", 1),
            SpanKind::QueueWait => ("queue_wait", 1),
            SpanKind::TestPass => ("test", 1),
            SpanKind::TestFail => ("test_fail", 2),
            SpanKind::Analysis => ("analysis", 1),
        };
        spans_json.push(serde_json::json!({
            "traceId": trace_id,
            "spanId": format!("{:016x}", (idx as u64) + 2),
            "parentSpanId": root_span_id,
            "name": sp.label,
            "kind": 1,
            "startTimeUnixNano": s_ns.to_string(),
            "endTimeUnixNano": e_ns.to_string(),
            "attributes": [
                {"key": "git_mq.span.kind", "value": {"stringValue": kind_str}},
            ],
            "status": {"code": status_code}
        }));
    }

    let doc = serde_json::json!({
        "resourceSpans": [{
            "resource": {
                "attributes": [
                    {"key": "service.name", "value": {"stringValue": "git-mq"}}
                ]
            },
            "scopeSpans": [{
                "scope": {"name": "git-mq.timeline"},
                "spans": spans_json
            }]
        }]
    });
    serde_json::to_string_pretty(&doc).unwrap_or_default()
}

/// Resolve an external trace viewer (`$MQ_TRACE_VIEWER` or `otel-explorer` on `PATH`).
pub fn resolve_trace_viewer() -> Option<String> {
    if let Ok(v) = std::env::var("MQ_TRACE_VIEWER") {
        let t = v.trim();
        if !t.is_empty() {
            return Some(t.to_string());
        }
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let cand = dir.join("otel-explorer");
        if cand.is_file() {
            return Some(cand.to_string_lossy().into_owned());
        }
    }
    None
}

/// Export a batch's timeline to a temp OTLP JSON file for external viewers like `otel-explorer`.
pub fn export_batch_otlp(paths: &MqPaths, batch_number: u64) -> Option<std::path::PathBuf> {
    let tl = load_batch_timeline(paths, batch_number)?;
    let out = std::env::temp_dir().join(format!("git-mq-batch-{batch_number}.otlp.json"));
    std::fs::write(&out, to_otlp_json(&tl)).ok()?;
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_chrome_trace_and_classifies_spans() {
        let trace = r#"{
          "traceEvents": [
            {"cat":"action processing","name":"Compiling Rust rlib starlift_emit (36 files)","ts":1000000,"dur":38500000},
            {"cat":"Remote execution queuing time","name":"queue","ts":5000000,"dur":12000000},
            {"cat":"action processing","name":"Testing //site:smoke_test","ts":40000000,"dur":3200000}
          ]
        }"#;
        let tl = parse_chrome_trace(trace, 360).unwrap();
        assert_eq!(tl.batch_number, 360);
        assert_eq!(tl.spans.len(), 3);
        assert_eq!(tl.spans[0].kind, SpanKind::Compile);
        assert!((tl.spans[0].dur_s - 38.5).abs() < 0.01);
        assert_eq!(tl.spans[1].kind, SpanKind::QueueWait);
        assert_eq!(tl.spans[2].kind, SpanKind::TestPass);
        assert!((tl.total_s - 42.2).abs() < 0.1);
    }

    #[test]
    fn parses_bep_timeline_fallback_spans() {
        let bep = [
            r#"{"started":{"startTimeMillis":"10000"}}"#,
            r#"{"id":{"testResult":{"label":"//a:ok"}},"testResult":{"status":"PASSED","testAttemptStartMillisEpoch":"12000","testAttemptDurationMillis":"1500"}}"#,
            r#"{"id":{"testResult":{"label":"//a:bad"}},"testResult":{"status":"FAILED","testAttemptStartMillisEpoch":"14000","testAttemptDurationMillis":"2000"}}"#,
        ]
        .join("\n");
        let tl = parse_bep_timeline(&bep, 361).unwrap();
        assert_eq!(tl.spans.len(), 2);
        assert_eq!(tl.spans[0].kind, SpanKind::TestPass);
        assert_eq!(tl.spans[1].kind, SpanKind::TestFail);
        assert!((tl.total_s - 6.0).abs() < 0.01);
    }

    #[test]
    fn converts_timeline_to_valid_otlp_json() {
        let tl = parse_chrome_trace(
            r#"{"traceEvents":[
                {"cat":"action processing","name":"Compiling Rust rlib a (1 file)","ts":0,"dur":2000000}
            ]}"#,
            42,
        )
        .unwrap();
        let otlp = to_otlp_json(&tl);
        let v: Value = serde_json::from_str(&otlp).unwrap();
        let spans = v["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .unwrap();
        assert_eq!(spans.len(), 2); // root batch span + 1 action span
        assert_eq!(spans[0]["name"], "git-mq batch #42");
        assert_eq!(spans[1]["name"], "rlib a (1 file)");
    }
}
