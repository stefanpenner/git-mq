//! Idiomatic OpenTelemetry tracing for `git-mq`.
//!
//! - Emits real-timestamp OTLP JSON (`resourceSpans`) for every batch lifecycle stage
//!   into `<logs_dir>/batch-<N>.otlp.json`.
//! - Propagates W3C Trace Context (`TRACEPARENT`, `TRACESTATE`) and standard OTel env vars
//!   (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_RESOURCE_ATTRIBUTES`)
//!   into every child process (`impact`, `gates`, `hooks`, `fixer`).
//! - Runs a tiny stdlib loopback OTLP/HTTP spooler (`127.0.0.1:0`, `POST /v1/traces`) that
//!   captures raw JSON or protobuf payloads from any OTel-compliant child into
//!   `<logs_dir>/batch-<N>.traces/` with zero protobuf/OTel decoding dependencies.
//! - Special-cases Bazel's `batch-<N>-*-profile.gz` files alongside OTel files when
//!   launching `otel-explorer` (`ote`).

use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::engine::lock::MqPaths;

static ID_SEQ: AtomicU64 = AtomicU64::new(1);

/// Return current wall-clock time in Unix nanoseconds.
pub fn now_unix_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Generate a non-zero 128-bit lowercase hex trace ID (32 hex chars).
pub fn new_trace_id() -> String {
    let nanos = now_unix_nanos();
    let pid = u64::from(std::process::id());
    let seq = ID_SEQ.fetch_add(1, Ordering::Relaxed);
    let hi = mix64((nanos as u64) ^ pid.rotate_left(17) ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let lo = mix64(((nanos >> 64) as u64) ^ seq.rotate_left(31) ^ hi);
    let hi = if hi == 0 && lo == 0 { 1 } else { hi };
    format!("{hi:016x}{lo:016x}")
}

/// Generate a non-zero 64-bit lowercase hex span ID (16 hex chars).
pub fn new_span_id() -> String {
    let nanos = now_unix_nanos() as u64;
    let pid = u64::from(std::process::id());
    let seq = ID_SEQ.fetch_add(1, Ordering::Relaxed);
    let v = mix64(nanos ^ pid.rotate_left(23) ^ seq.wrapping_mul(0x517c_c1b7_2722_0a95));
    let v = if v == 0 { 1 } else { v };
    format!("{v:016x}")
}

/// Parse a W3C `TRACEPARENT` (`00-<32hex>-<16hex>-<2hex>`) into `(trace_id, parent_span_id)`.
pub fn parse_traceparent(raw: &str) -> Option<(String, String)> {
    let parts: Vec<&str> = raw.trim().split('-').collect();
    if parts.len() != 4 {
        return None;
    }
    let (ver, tid, sid, flags) = (parts[0], parts[1], parts[2], parts[3]);
    if ver.len() != 2 || tid.len() != 32 || sid.len() != 16 || flags.len() != 2 {
        return None;
    }
    if ver.eq_ignore_ascii_case("ff") {
        return None;
    }
    let all_hex = |s: &str| s.bytes().all(|b| b.is_ascii_hexdigit());
    if !all_hex(ver) || !all_hex(tid) || !all_hex(sid) || !all_hex(flags) {
        return None;
    }
    if tid.bytes().all(|b| b == b'0') || sid.bytes().all(|b| b == b'0') {
        return None;
    }
    Some((tid.to_ascii_lowercase(), sid.to_ascii_lowercase()))
}

/// Format a sampled W3C `TRACEPARENT` header/env value.
pub fn format_traceparent(trace_id: &str, span_id: &str) -> String {
    format!("00-{trace_id}-{span_id}-01")
}

/// Read and validate `TRACEPARENT` from the current process environment, if present.
pub fn current_env_traceparent() -> Option<String> {
    let raw = std::env::var("TRACEPARENT").ok()?;
    let (tid, sid) = parse_traceparent(&raw)?;
    Some(format_traceparent(&tid, &sid))
}

/// Minimal loopback OTLP/HTTP spooler (`POST /v1/traces`) writing raw JSON or protobuf
/// payloads from OTel-compliant child processes into `<traces_dir>/otlp-<seq>.{json,pb}`.
pub struct OtlpSpooler {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl OtlpSpooler {
    /// Bind an ephemeral loopback listener. Returns `None` if binding is blocked.
    pub fn start(traces_dir: PathBuf, upstream_endpoint: Option<String>) -> Option<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").ok()?;
        let addr = listener.local_addr().ok()?;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let seq = Arc::new(AtomicU64::new(1));

        let handle = thread::Builder::new()
            .name("git-mq-otlp-spooler".into())
            .spawn(move || {
                while !stop_bg.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            if stop_bg.load(Ordering::Acquire) {
                                break;
                            }
                            let _ = handle_otlp_conn(
                                stream,
                                &traces_dir,
                                &seq,
                                upstream_endpoint.as_deref(),
                            );
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
            })
            .ok()?;

        Some(Self {
            addr,
            stop,
            handle: Some(handle),
        })
    }

    pub fn endpoint_url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for OtlpSpooler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(50));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn handle_otlp_conn(
    mut stream: TcpStream,
    traces_dir: &Path,
    seq: &AtomicU64,
    upstream: Option<&str>,
) -> std::io::Result<()> {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));

    let (headers_raw, mut body) = read_http_request(&mut stream)?;
    let first_line = headers_raw.lines().next().unwrap_or("");
    let is_traces_post = first_line.starts_with("POST ") && first_line.contains("/v1/traces");

    let mut content_type = String::new();
    let mut is_chunked = false;
    let mut content_len: Option<usize> = None;
    for line in headers_raw.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            match key.as_str() {
                "content-type" => content_type = val.to_ascii_lowercase(),
                "content-length" => content_len = val.parse::<usize>().ok(),
                "transfer-encoding" if val.to_ascii_lowercase().contains("chunked") => {
                    is_chunked = true;
                }
                _ => {}
            }
        }
    }

    if is_chunked {
        body = read_chunked_body(&mut stream, body)?;
    } else if let Some(len) = content_len {
        let cap = len.min(32 * 1024 * 1024);
        if body.len() < cap {
            let mut rem = vec![0u8; cap - body.len()];
            let _ = stream.read_exact(&mut rem);
            body.extend_from_slice(&rem);
        } else if body.len() > cap {
            body.truncate(cap);
        }
    }

    if is_traces_post && !body.is_empty() {
        let _ = fs::create_dir_all(traces_dir);
        let ext = if content_type.contains("protobuf") {
            "pb"
        } else {
            "json"
        };
        let idx = seq.fetch_add(1, Ordering::Relaxed);
        let tmp = traces_dir.join(format!(".otlp-{idx:04}.{ext}.tmp"));
        let dst = traces_dir.join(format!("otlp-{idx:04}.{ext}"));
        if fs::write(&tmp, &body).is_ok() {
            let _ = fs::rename(&tmp, &dst);
        }
        if let Some(up) = upstream {
            forward_otlp_best_effort(up, &content_type, &body);
        }
    }

    let resp = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
    let _ = stream.write_all(resp);
    let _ = stream.flush();
    Ok(())
}

fn read_http_request(stream: &mut TcpStream) -> std::io::Result<(String, Vec<u8>)> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            return Ok((String::from_utf8_lossy(&buf).into_owned(), Vec::new()));
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
        if buf.len() > 64 * 1024 {
            return Ok((String::from_utf8_lossy(&buf).into_owned(), Vec::new()));
        }
    }
    let headers = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let rest = buf[header_end..].to_vec();
    Ok((headers, rest))
}

fn read_chunked_body(stream: &mut TcpStream, mut buf: Vec<u8>) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut tmp = [0u8; 4096];
    let mut cursor = 0usize;
    loop {
        while !buf[cursor..].windows(2).any(|w| w == b"\r\n") {
            let n = stream.read(&mut tmp)?;
            if n == 0 {
                return Ok(out);
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let rel = buf[cursor..].windows(2).position(|w| w == b"\r\n").unwrap_or(0);
        let line = String::from_utf8_lossy(&buf[cursor..cursor + rel]);
        let size_hex = line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_hex, 16).unwrap_or(0);
        cursor += rel + 2;
        if size == 0 {
            break;
        }
        while buf.len() < cursor + size + 2 {
            let n = stream.read(&mut tmp)?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let end = (cursor + size).min(buf.len());
        out.extend_from_slice(&buf[cursor..end]);
        cursor = (cursor + size + 2).min(buf.len());
        if out.len() > 32 * 1024 * 1024 {
            break;
        }
    }
    Ok(out)
}

/// Best-effort raw HTTP POST forward to a plain `http://host:port` upstream OTLP receiver
/// (e.g. `otel-explorer --listen` or a local collector). Never blocks or fails the batch.
fn forward_otlp_best_effort(endpoint: &str, content_type: &str, body: &[u8]) {
    let Some(stripped) = endpoint.strip_prefix("http://") else {
        return;
    };
    let (host_port, base_path) = match stripped.split_once('/') {
        Some((hp, rest)) => (hp, format!("/{}", rest.trim_end_matches('/'))),
        None => (stripped, String::new()),
    };
    let path = if base_path.ends_with("/v1/traces") {
        base_path
    } else {
        format!("{base_path}/v1/traces")
    };
    let Ok(mut conn) = TcpStream::connect(host_port) else {
        return;
    };
    let _ = conn.set_write_timeout(Some(Duration::from_millis(500)));
    let ct = if content_type.is_empty() {
        "application/json"
    } else {
        content_type
    };
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = conn.write_all(req.as_bytes());
    let _ = conn.write_all(body);
    let _ = conn.flush();
}

#[derive(Debug, Clone)]
struct RecordedSpan {
    span_id: String,
    parent_span_id: Option<String>,
    name: String,
    start_ns: u128,
    end_ns: u128,
    ok: bool,
    attrs: Vec<(String, String)>,
    links: Vec<(String, String)>,
}

/// Active OTel tracer for a single merge-queue batch.
pub struct BatchTracer {
    batch_number: u64,
    repo_name: String,
    trace_id: String,
    root_span_id: String,
    parent_span_id: Option<String>,
    root_start_ns: u128,
    root_links: Vec<(String, String)>,
    otlp_path: PathBuf,
    upstream_endpoint: Option<String>,
    spooler: Option<OtlpSpooler>,
    spans: Mutex<Vec<RecordedSpan>>,
    finished: AtomicBool,
}

/// An in-flight stage span inside a `BatchTracer`.
pub struct StageSpan<'a> {
    tracer: &'a BatchTracer,
    stage: String,
    span_id: String,
    start_ns: u128,
    attrs: Vec<(String, String)>,
    done: bool,
}

impl BatchTracer {
    /// Start tracing a batch, spawning a loopback OTLP spooler for child processes.
    pub fn start(
        logs_dir: &Path,
        batch_number: u64,
        repo_name: impl Into<String>,
        item_traceparents: &[String],
    ) -> Self {
        let (trace_id, parent_span_id) = current_env_traceparent()
            .and_then(|tp| parse_traceparent(&tp))
            .map(|(t, p)| (t, Some(p)))
            .unwrap_or_else(|| (new_trace_id(), None));
        let root_span_id = new_span_id();
        let root_links: Vec<(String, String)> = item_traceparents
            .iter()
            .filter_map(|tp| parse_traceparent(tp))
            .collect();
        let otlp_path = logs_dir.join(format!("batch-{batch_number}.otlp.json"));
        let traces_dir = logs_dir.join(format!("batch-{batch_number}.traces"));
        let upstream_endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let spooler = OtlpSpooler::start(traces_dir, upstream_endpoint.clone());

        let tracer = Self {
            batch_number,
            repo_name: repo_name.into(),
            trace_id,
            root_span_id,
            parent_span_id,
            root_start_ns: now_unix_nanos(),
            root_links,
            otlp_path,
            upstream_endpoint,
            spooler,
            spans: Mutex::new(Vec::new()),
            finished: AtomicBool::new(false),
        };
        tracer.flush(None);
        tracer
    }

    pub fn trace_id(&self) -> &str {
        &self.trace_id
    }

    pub fn root_span_id(&self) -> &str {
        &self.root_span_id
    }

    /// Begin a named stage span (`coalesce`, `impact`, `prepare_worktree`, `apply_commits`,
    /// `gate:<name>`, `push`, etc.) parented directly under the batch root span.
    pub fn start_stage(&self, stage: impl Into<String>, attrs: Vec<(String, String)>) -> StageSpan<'_> {
        StageSpan {
            tracer: self,
            stage: stage.into(),
            span_id: new_span_id(),
            start_ns: now_unix_nanos(),
            attrs,
            done: false,
        }
    }

    /// Record a completed span whose start/end timestamps are already known (e.g. coalesce).
    pub fn record_span(
        &self,
        name: impl Into<String>,
        start_ns: u128,
        end_ns: u128,
        ok: bool,
        attrs: Vec<(String, String)>,
    ) {
        if let Ok(mut list) = self.spans.lock() {
            list.push(RecordedSpan {
                span_id: new_span_id(),
                parent_span_id: Some(self.root_span_id.clone()),
                name: name.into(),
                start_ns,
                end_ns: end_ns.max(start_ns),
                ok,
                attrs,
                links: Vec::new(),
            });
        }
        self.flush(None);
    }

    /// Standard W3C + OTel env vars to inject into any child process launched under `span_id`.
    pub fn child_env(
        &self,
        stage: &str,
        span_id: &str,
        candidate_sha: Option<&str>,
    ) -> Vec<(String, String)> {
        let mut env = vec![
            (
                "TRACEPARENT".into(),
                format_traceparent(&self.trace_id, span_id),
            ),
            (
                "TRACESTATE".into(),
                format!("git-mq=batch:{},stage:{stage}", self.batch_number),
            ),
        ];
        if let Some(ref sp) = self.spooler {
            env.push(("OTEL_EXPORTER_OTLP_ENDPOINT".into(), sp.endpoint_url()));
            env.push(("OTEL_EXPORTER_OTLP_PROTOCOL".into(), "http/json".into()));
        } else if let Some(ref up) = self.upstream_endpoint {
            env.push(("OTEL_EXPORTER_OTLP_ENDPOINT".into(), up.clone()));
        }
        let mut res_attrs = format!(
            "git_mq.batch={},git_mq.stage={},git_mq.repo={}",
            self.batch_number, stage, self.repo_name
        );
        if let Some(sha) = candidate_sha.filter(|s| !s.is_empty()) {
            res_attrs.push_str(&format!(",git_mq.sha={sha}"));
        }
        env.push(("OTEL_RESOURCE_ATTRIBUTES".into(), res_attrs));
        env
    }

    /// Finalize the batch root span and flush `.otlp.json` (and forward upstream if set).
    pub fn finish(&self, ok: bool, extra_attrs: Vec<(String, String)>) {
        if self.finished.swap(true, Ordering::AcqRel) {
            return;
        }
        let payload = self.flush(Some((ok, extra_attrs)));
        if let (Some(ref up), Some(body)) = (&self.upstream_endpoint, payload) {
            forward_otlp_best_effort(up, "application/json", body.as_bytes());
        }
    }

    fn flush(&self, final_root: Option<(bool, Vec<(String, String)>)>) -> Option<String> {
        let now_ns = now_unix_nanos().max(self.root_start_ns);
        let (root_ok, mut root_attrs) = match final_root {
            Some((ok, attrs)) => (ok, attrs),
            None => (true, Vec::new()),
        };
        root_attrs.push(("git_mq.batch".into(), self.batch_number.to_string()));
        root_attrs.push(("git_mq.repo".into(), self.repo_name.clone()));

        let root = RecordedSpan {
            span_id: self.root_span_id.clone(),
            parent_span_id: self.parent_span_id.clone(),
            name: "MQ Batch".into(),
            start_ns: self.root_start_ns,
            end_ns: now_ns,
            ok: root_ok,
            attrs: root_attrs,
            links: self.root_links.clone(),
        };

        let mut spans_json = Vec::new();
        spans_json.push(span_to_otlp_json(&self.trace_id, &root, 2));
        if let Ok(list) = self.spans.lock() {
            for sp in list.iter() {
                spans_json.push(span_to_otlp_json(&self.trace_id, sp, 1));
            }
        }

        let doc = json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": "git-mq"}},
                        {"key": "git_mq.repo", "value": {"stringValue": self.repo_name}},
                    ]
                },
                "scopeSpans": [{
                    "scope": {"name": "git-mq", "version": env!("CARGO_PKG_VERSION")},
                    "spans": spans_json
                }]
            }]
        });

        let body = serde_json::to_string(&doc).ok()?;
        if let Some(parent) = self.otlp_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let tmp = self.otlp_path.with_extension("otlp.json.tmp");
        if fs::write(&tmp, body.as_bytes()).is_ok() {
            let _ = fs::rename(&tmp, &self.otlp_path);
        }
        Some(body)
    }
}

impl std::fmt::Debug for BatchTracer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BatchTracer")
            .field("batch_number", &self.batch_number)
            .field("trace_id", &self.trace_id)
            .finish()
    }
}

impl Drop for BatchTracer {
    fn drop(&mut self) {
        if !self.finished.load(Ordering::Acquire) {
            self.finish(true, Vec::new());
        }
    }
}

impl<'a> StageSpan<'a> {
    pub fn span_id(&self) -> &str {
        &self.span_id
    }

    pub fn child_env(&self, candidate_sha: Option<&str>) -> Vec<(String, String)> {
        self.tracer
            .child_env(&self.stage, &self.span_id, candidate_sha)
    }

    pub fn finish(mut self, ok: bool, extra_attrs: Vec<(String, String)>) {
        self.done = true;
        let mut attrs = std::mem::take(&mut self.attrs);
        attrs.extend(extra_attrs);
        if let Ok(mut list) = self.tracer.spans.lock() {
            list.push(RecordedSpan {
                span_id: self.span_id.clone(),
                parent_span_id: Some(self.tracer.root_span_id.clone()),
                name: self.stage.clone(),
                start_ns: self.start_ns,
                end_ns: now_unix_nanos().max(self.start_ns),
                ok,
                attrs,
                links: Vec::new(),
            });
        }
        self.tracer.flush(None);
    }
}

impl Drop for StageSpan<'_> {
    fn drop(&mut self) {
        if !self.done {
            if let Ok(mut list) = self.tracer.spans.lock() {
                list.push(RecordedSpan {
                    span_id: self.span_id.clone(),
                    parent_span_id: Some(self.tracer.root_span_id.clone()),
                    name: self.stage.clone(),
                    start_ns: self.start_ns,
                    end_ns: now_unix_nanos().max(self.start_ns),
                    ok: false,
                    attrs: std::mem::take(&mut self.attrs),
                    links: Vec::new(),
                });
            }
            self.tracer.flush(None);
        }
    }
}

fn span_to_otlp_json(trace_id: &str, sp: &RecordedSpan, kind: u32) -> Value {
    let attrs: Vec<Value> = sp
        .attrs
        .iter()
        .map(|(k, v)| json!({"key": k, "value": {"stringValue": v}}))
        .collect();
    let mut obj = json!({
        "traceId": trace_id,
        "spanId": sp.span_id,
        "name": sp.name,
        "kind": kind,
        "startTimeUnixNano": sp.start_ns.to_string(),
        "endTimeUnixNano": sp.end_ns.to_string(),
        "attributes": attrs,
        "status": {"code": if sp.ok { 1 } else { 2 }},
    });
    if let Some(ref pid) = sp.parent_span_id {
        obj["parentSpanId"] = json!(pid);
    }
    if !sp.links.is_empty() {
        let links: Vec<Value> = sp
            .links
            .iter()
            .map(|(tid, sid)| json!({"traceId": tid, "spanId": sid}))
            .collect();
        obj["links"] = json!(links);
    }
    obj
}

/// Resolve an external OTel trace viewer: `$MQ_TRACE_VIEWER`, then `otel-explorer`, then `ote`.
pub fn resolve_trace_viewer() -> Option<String> {
    if let Ok(v) = std::env::var("MQ_TRACE_VIEWER") {
        let trimmed = v.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    let path_var = std::env::var_os("PATH")?;
    for bin in ["otel-explorer", "ote"] {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join(bin);
            if cand.is_file() {
                return Some(cand.to_string_lossy().into_owned());
            }
        }
    }
    None
}

/// Collect all trace files for a single batch in deterministic order:
/// 1. `<logs_dir>/batch-<N>.otlp.json` (`git-mq` envelope spans)
/// 2. `<logs_dir>/batch-<N>.traces/*` (child OTLP JSON/protobuf payloads)
/// 3. `<logs_dir>/batch-<N>-*-profile.gz` (Bazel special-case profiles: Linux, Windows, etc.)
pub fn collect_batch_trace_files(paths: &MqPaths, batch_number: u64) -> Vec<PathBuf> {
    let mut files = Vec::new();

    let otlp = paths.logs_dir.join(format!("batch-{batch_number}.otlp.json"));
    if otlp.is_file() {
        files.push(otlp);
    }

    let traces_dir = paths.logs_dir.join(format!("batch-{batch_number}.traces"));
    if let Ok(entries) = fs::read_dir(&traces_dir) {
        let mut child_files: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && !p
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with('.'))
            })
            .collect();
        child_files.sort();
        files.extend(child_files);
    }

    let prefix = format!("batch-{batch_number}-");
    if let Ok(entries) = fs::read_dir(&paths.logs_dir) {
        let mut profiles: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with(&prefix) && n.ends_with("-profile.gz"))
            })
            .collect();
        profiles.sort();
        files.extend(profiles);
    }

    files
}

/// List all batch numbers in `logs_dir` that have at least one OTel or Bazel profile trace.
pub fn list_traced_batches(paths: &MqPaths) -> Vec<u64> {
    let mut nums = BTreeSet::new();
    let Ok(entries) = fs::read_dir(&paths.logs_dir) else {
        return Vec::new();
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(s) = name.to_str() else {
            continue;
        };
        let Some(rest) = s.strip_prefix("batch-") else {
            continue;
        };
        let is_trace = s.ends_with(".otlp.json")
            || s.ends_with(".traces")
            || s.ends_with("-profile.gz");
        if !is_trace {
            continue;
        }
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        if let Ok(n) = digits.parse::<u64>() {
            if n > 0 {
                nums.insert(n);
            }
        }
    }
    nums.into_iter().collect()
}

/// Collect trace files across the last `limit` traced batches (chronological order).
pub fn collect_recent_trace_files(paths: &MqPaths, limit: usize) -> (Vec<u64>, Vec<PathBuf>) {
    let all = list_traced_batches(paths);
    let take = limit.max(1);
    let start = all.len().saturating_sub(take);
    let batches = all[start..].to_vec();
    let mut files = Vec::new();
    for &b in &batches {
        files.extend(collect_batch_trace_files(paths, b));
    }
    (batches, files)
}

/// Find the most recent traced batch strictly earlier than `batch_number`.
pub fn prev_traced_batch(paths: &MqPaths, batch_number: u64) -> Option<u64> {
    list_traced_batches(paths)
        .into_iter()
        .rfind(|&b| b < batch_number)
}

/// Build a single combined OTLP JSON file only when `otel-explorer diff` needs one file per
/// side and a batch has multiple files (prefers `batch-<N>.otlp.json` or single file directly).
pub fn primary_diff_trace_file(paths: &MqPaths, batch_number: u64) -> Option<PathBuf> {
    let files = collect_batch_trace_files(paths, batch_number);
    if files.is_empty() {
        return None;
    }
    // Prefer the primary Bazel profile if present (most action detail) when there's no
    // child OTLP trace, or batch-<N>.otlp.json when it's the sole file.
    if let Some(p) = files.iter().find(|p| {
        p.file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.ends_with("-verify-profile.gz"))
    }) {
        return Some(p.clone());
    }
    files.into_iter().next()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn parses_valid_and_rejects_invalid_traceparent() {
        let valid = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let (tid, sid) = parse_traceparent(valid).expect("valid traceparent");
        assert_eq!(tid, "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(sid, "00f067aa0ba902b7");
        assert!(parse_traceparent("ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").is_none());
        assert!(parse_traceparent("00-00000000000000000000000000000000-00f067aa0ba902b7-01").is_none());
        assert!(parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01").is_none());
        assert!(parse_traceparent("not-a-traceparent").is_none());
    }

    #[test]
    fn batch_tracer_spools_child_otlp_and_writes_valid_envelope() {
        let tmp = TempDir::new().unwrap();
        let paths = MqPaths::from_common_dir(tmp.path());
        fs::create_dir_all(&paths.logs_dir).unwrap();
        let logs = paths.logs_dir.clone();
        let item_tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_string();
        let tracer = BatchTracer::start(&logs, 42, "demo-repo", &[item_tp]);

        let stage = tracer.start_stage("gate:verify", vec![("gate".into(), "verify".into())]);
        let env = stage.child_env(Some("deadbeef"));
        let env_map: std::collections::HashMap<_, _> = env.into_iter().collect();
        let tp = env_map.get("TRACEPARENT").expect("TRACEPARENT");
        let (tid, sid) = parse_traceparent(tp).expect("valid child TRACEPARENT");
        assert_eq!(tid, tracer.trace_id());
        assert_eq!(sid, stage.span_id());
        assert_eq!(
            env_map.get("OTEL_EXPORTER_OTLP_PROTOCOL").map(String::as_str),
            Some("http/json")
        );

        // Simulate an OTel-compliant child posting raw OTLP JSON to OTEL_EXPORTER_OTLP_ENDPOINT.
        if let Some(ep) = env_map.get("OTEL_EXPORTER_OTLP_ENDPOINT") {
            let hp = ep.strip_prefix("http://").unwrap();
            let mut conn = TcpStream::connect(hp).unwrap();
            let payload = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"name":"child-span"}]}]}]}"#;
            let req = format!(
                "POST /v1/traces HTTP/1.1\r\nHost: {hp}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
                payload.len()
            );
            conn.write_all(req.as_bytes()).unwrap();
            let mut resp = String::new();
            let _ = conn.read_to_string(&mut resp);
            assert!(resp.starts_with("HTTP/1.1 200 OK"));
        }

        stage.finish(true, vec![("exit_code".into(), "0".into())]);
        tracer.finish(true, vec![("landed".into(), "1".into())]);

        // Also drop a Bazel profile file and verify unified discovery.
        fs::write(logs.join("batch-42-verify-profile.gz"), b"fake-gz").unwrap();
        fs::write(logs.join("batch-42-verify-win-profile.gz"), b"fake-win-gz").unwrap();

        let files = collect_batch_trace_files(&paths, 42);
        assert_eq!(files.len(), 4, "expected envelope + child otlp + linux gz + win gz: {files:?}");
        assert!(files[0].ends_with("batch-42.otlp.json"));
        assert!(files[1].to_string_lossy().contains("batch-42.traces"));
        assert!(files[2].ends_with("batch-42-verify-profile.gz"));
        assert!(files[3].ends_with("batch-42-verify-win-profile.gz"));

        let doc: Value = serde_json::from_str(&fs::read_to_string(&files[0]).unwrap()).unwrap();
        let spans = doc["resourceSpans"][0]["scopeSpans"][0]["spans"].as_array().unwrap();
        assert_eq!(spans.len(), 2);
        assert_eq!(spans[0]["name"], "MQ Batch");
        assert_eq!(spans[0]["links"][0]["traceId"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(spans[1]["name"], "gate:verify");
        assert_eq!(spans[1]["parentSpanId"], spans[0]["spanId"]);
    }

    #[test]
    fn otlp_spooler_drops_cleanly_immediately_and_after_request() {
        let tmp = TempDir::new().unwrap();
        let traces_dir = tmp.path().join("traces");

        // Immediate drop with zero requests must unblock blocking accept() and join in < 200ms.
        let spooler = OtlpSpooler::start(traces_dir.clone(), None).expect("spooler start");
        let t0 = std::time::Instant::now();
        drop(spooler);
        let elapsed_immediate = t0.elapsed();
        assert!(
            elapsed_immediate < Duration::from_millis(200),
            "immediate OtlpSpooler drop took {:?}",
            elapsed_immediate
        );

        // Drop after handling one POST /v1/traces request must also join in < 200ms.
        let spooler = OtlpSpooler::start(traces_dir.clone(), None).expect("spooler start");
        let ep = spooler.endpoint_url();
        let hp = ep.strip_prefix("http://").unwrap();
        let mut conn = TcpStream::connect(hp).unwrap();
        let payload = r#"{"resourceSpans":[]}"#;
        let req = format!(
            "POST /v1/traces HTTP/1.1\r\nHost: {hp}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
            payload.len()
        );
        conn.write_all(req.as_bytes()).unwrap();
        let mut resp = String::new();
        let _ = conn.read_to_string(&mut resp);
        assert!(resp.starts_with("HTTP/1.1 200 OK"));
        drop(conn);

        let t1 = std::time::Instant::now();
        drop(spooler);
        let elapsed_after_req = t1.elapsed();
        assert!(
            elapsed_after_req < Duration::from_millis(200),
            "OtlpSpooler drop after request took {:?}",
            elapsed_after_req
        );

        let spooled: Vec<_> = fs::read_dir(&traces_dir)
            .unwrap()
            .flatten()
            .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("json"))
            .collect();
        assert_eq!(spooled.len(), 1, "expected 1 spooled OTLP JSON file");
    }
}
