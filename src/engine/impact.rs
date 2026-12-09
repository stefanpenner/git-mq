use anyhow::{bail, Context, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::engine::config::ImpactConfig;

/// Scope classification for a single commit/item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ImpactMode {
    Scoped,
    #[default]
    Barrier,
}

impl ImpactMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Scoped => "scoped",
            Self::Barrier => "barrier",
        }
    }
}

/// Low-cardinality cause classification whenever an item falls back to `ImpactMode::Barrier`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum BarrierClass {
    #[default]
    None,
    Structural,
    MqBarrierTag,
    ModuleRef,
    Untracked,
    ErrorOrTimeout,
}

impl BarrierClass {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Structural => "structural",
            Self::MqBarrierTag => "mq_barrier_tag",
            Self::ModuleRef => "module_ref",
            Self::Untracked => "untracked",
            Self::ErrorOrTimeout => "error_or_timeout",
        }
    }
}

/// Full impact result for one candidate change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ItemImpact {
    pub mode: ImpactMode,
    #[serde(default)]
    pub barrier_class: BarrierClass,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Targets coupled through the build DAG (excluding universal sinks such as legal audits).
    #[serde(default)]
    pub affected: Vec<String>,
    /// Targets that must build/test for this change.
    #[serde(default)]
    pub verify: Vec<String>,
}

impl ItemImpact {
    pub fn barrier(reason: impl Into<String>) -> Self {
        Self::barrier_with(BarrierClass::Structural, reason)
    }

    pub fn barrier_with(class: BarrierClass, reason: impl Into<String>) -> Self {
        Self {
            mode: ImpactMode::Barrier,
            barrier_class: class,
            reason: Some(reason.into()),
            affected: Vec::new(),
            verify: Vec::new(),
        }
    }

    pub fn summary(&self) -> ImpactSummary {
        ImpactSummary {
            mode: self.mode,
            affected_count: self.affected.len(),
            verify_count: self.verify.len(),
        }
    }
}

/// Compact per-item impact metadata persisted in `state.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImpactSummary {
    pub mode: ImpactMode,
    pub affected_count: usize,
    pub verify_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactChange {
    pub id: String,
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactRequest {
    pub schema_version: u32,
    pub base_sha: String,
    pub changes: Vec<ImpactChange>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactResponse {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub results: HashMap<String, ItemImpact>,
}

fn default_schema_version() -> u32 {
    1
}

/// Concrete overlap between two candidate changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverlapDetail {
    pub independent: bool,
    pub barrier_involved: bool,
    pub overlapping_paths: Vec<String>,
    pub overlapping_affected: Vec<String>,
}

/// Return true iff changes A and B are both `Scoped` and share zero changed paths and zero
/// coupled `affected` build targets.
pub fn are_independent(
    a_paths: &[String],
    a_impact: &ItemImpact,
    b_paths: &[String],
    b_impact: &ItemImpact,
) -> bool {
    overlap_detail(a_paths, a_impact, b_paths, b_impact).independent
}

/// Compute exact path and build-graph overlap between two candidate changes.
pub fn overlap_detail(
    a_paths: &[String],
    a_impact: &ItemImpact,
    b_paths: &[String],
    b_impact: &ItemImpact,
) -> OverlapDetail {
    let ap: HashSet<&str> = a_paths.iter().map(String::as_str).collect();
    let overlapping_paths: Vec<String> = b_paths
        .iter()
        .filter(|p| ap.contains(p.as_str()))
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let aa: HashSet<&str> = a_impact.affected.iter().map(String::as_str).collect();
    let overlapping_affected: Vec<String> = b_impact
        .affected
        .iter()
        .filter(|t| aa.contains(t.as_str()))
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let barrier_involved =
        a_impact.mode == ImpactMode::Barrier || b_impact.mode == ImpactMode::Barrier;
    let independent =
        !barrier_involved && overlapping_paths.is_empty() && overlapping_affected.is_empty();

    OverlapDetail {
        independent,
        barrier_involved,
        overlapping_paths,
        overlapping_affected,
    }
}

/// Analyze a batch of candidate changes on the clean `base_sha` checkout in `worktree`.
///
/// Always fails closed: any analyzer error, timeout, or invalid payload returns `Barrier`
/// so verification safely runs the full configured gate set.
pub fn analyze_batch(
    cfg: &ImpactConfig,
    worktree: &Path,
    base_sha: &str,
    changes: &[(String, Vec<String>)],
) -> HashMap<String, ItemImpact> {
    if changes.is_empty() {
        return HashMap::new();
    }

    if let Some(cmd) = cfg.cmd.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        return match run_external_cmd(cmd, cfg.timeout_secs.max(1), worktree, base_sha, changes) {
            Ok(mut map) => {
                for (id, _) in changes {
                    let entry = map.entry(id.clone()).or_insert_with(|| {
                        ItemImpact::barrier_with(BarrierClass::ErrorOrTimeout, "missing impact result")
                    });
                    if entry.mode == ImpactMode::Barrier && entry.barrier_class == BarrierClass::None {
                        entry.barrier_class = BarrierClass::Structural;
                    }
                }
                map
            }
            Err(err) => barrier_all(
                changes,
                BarrierClass::ErrorOrTimeout,
                format!("impact cmd failed: {err}"),
            ),
        };
    }

    if cfg
        .driver
        .as_deref()
        .is_some_and(|d| d.trim().eq_ignore_ascii_case("bazel"))
    {
        return match analyze_bazel_batch(cfg, worktree, changes) {
            Ok(map) => map,
            Err(err) => barrier_all(
                changes,
                BarrierClass::ErrorOrTimeout,
                format!("bazel impact query failed: {err}"),
            ),
        };
    }

    barrier_all(
        changes,
        BarrierClass::ErrorOrTimeout,
        "no [impact] driver or cmd configured",
    )
}

fn barrier_all(
    changes: &[(String, Vec<String>)],
    class: BarrierClass,
    reason: impl Into<String>,
) -> HashMap<String, ItemImpact> {
    let reason = reason.into();
    changes
        .iter()
        .map(|(id, _)| (id.clone(), ItemImpact::barrier_with(class, reason.clone())))
        .collect()
}

fn run_external_cmd(
    cmd: &str,
    timeout_secs: u64,
    worktree: &Path,
    base_sha: &str,
    changes: &[(String, Vec<String>)],
) -> Result<HashMap<String, ItemImpact>> {
    let req = ImpactRequest {
        schema_version: 1,
        base_sha: base_sha.to_string(),
        changes: changes
            .iter()
            .map(|(id, paths)| ImpactChange {
                id: id.clone(),
                paths: paths.clone(),
            })
            .collect(),
    };
    let payload = serde_json::to_vec(&req)?;
    let out = if cfg!(windows) {
        exec_with_timeout("cmd", &["/C", cmd], worktree, timeout_secs, Some(&payload))?
    } else {
        exec_with_timeout("sh", &["-c", cmd], worktree, timeout_secs, Some(&payload))?
    };

    if out.timed_out {
        bail!("timed out after {}s", timeout_secs);
    }
    if out.code != Some(0) {
        let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
        bail!("exit {:?}: {}", out.code, err);
    }
    let resp: ImpactResponse =
        serde_json::from_slice(&out.stdout).context("invalid impact JSON response")?;
    if resp.schema_version != 1 {
        bail!("unsupported impact schema_version {}", resp.schema_version);
    }
    Ok(resp.results)
}

const STRUCTURAL_BARRIER_GLOBS: &[&str] = &[
    "MODULE.bazel",
    "MODULE.bazel.*",
    "WORKSPACE",
    "WORKSPACE.bazel",
    ".bazelrc",
    ".bazelrc.*",
    ".bazelversion",
    ".bazelignore",
    ".mq.toml",
    "BUILD",
    "BUILD.bazel",
    "**/BUILD",
    "**/BUILD.bazel",
    "*.bzl",
    "**/*.bzl",
];

/// Extract repo-relative paths referenced via `//pkg:file` or `//:file` literals in `MODULE.bazel`.
pub fn extract_module_bazel_paths(worktree: &Path) -> Vec<String> {
    let path = worktree.join("MODULE.bazel");
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let mut out = BTreeSet::new();
    let bytes = raw.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let quote = bytes[i];
        if quote == b'"' || quote == b'\'' {
            let start = i + 1;
            if let Some(rel_end) = raw[start..].find(quote as char) {
                let lit = &raw[start..start + rel_end];
                if let Some(rest) = lit.strip_prefix("//") {
                    if let Some((pkg, target)) = rest.split_once(':') {
                        if !target.is_empty() && !pkg.contains('*') && !target.contains('*') {
                            let file_path = if pkg.is_empty() {
                                target.to_string()
                            } else {
                                format!("{pkg}/{target}")
                            };
                            out.insert(file_path);
                        }
                    }
                }
                i = start + rel_end + 1;
                continue;
            }
        }
        i += 1;
    }
    out.into_iter().collect()
}

fn build_barrier_globset(cfg: &ImpactConfig, worktree: &Path) -> Result<(GlobSet, HashSet<String>)> {
    let mut builder = GlobSetBuilder::new();
    for pat in STRUCTURAL_BARRIER_GLOBS {
        builder.add(Glob::new(pat)?);
    }
    for pat in &cfg.barrier_paths {
        let trimmed = pat.trim();
        if !trimmed.is_empty() {
            builder.add(Glob::new(trimmed).with_context(|| format!("invalid barrier glob '{trimmed}'"))?);
        }
    }
    let set = builder.build()?;
    let module_files: HashSet<String> = extract_module_bazel_paths(worktree).into_iter().collect();
    Ok((set, module_files))
}

fn analyze_bazel_batch(
    cfg: &ImpactConfig,
    worktree: &Path,
    changes: &[(String, Vec<String>)],
) -> Result<HashMap<String, ItemImpact>> {
    let (barrier_globs, module_files) = build_barrier_globset(cfg, worktree)?;
    let bazel = cfg.effective_bazel_bin();
    let timeout = cfg.timeout_secs.max(1);
    let universe_terms = cfg.effective_universe();
    let universe_expr = universe_terms.join(" + ");

    let barrier_targets = query_labels(
        bazel,
        worktree,
        timeout,
        &format!("attr('tags', '\\bmq-barrier\\b', {universe_expr})"),
    )?;
    let mut always_verify: BTreeSet<String> = query_labels(
        bazel,
        worktree,
        timeout,
        &format!("attr('tags', '\\bmq-always-verify\\b', {universe_expr})"),
    )?
    .into_iter()
    .collect();
    for t in &cfg.always_verify {
        let trimmed = t.trim();
        if !trimmed.is_empty() {
            always_verify.insert(trimmed.to_string());
        }
    }

    let mut ignore_affected: HashSet<String> = query_labels(
        bazel,
        worktree,
        timeout,
        &format!("attr('tags', '\\bmq-ignore-affected\\b', {universe_expr})"),
    )?
    .into_iter()
    .collect();
    ignore_affected.extend(always_verify.iter().cloned());
    for t in &cfg.exclude_affected {
        let trimmed = t.trim();
        if !trimmed.is_empty() {
            ignore_affected.insert(trimmed.to_string());
        }
    }

    let test_suites: HashSet<String> = query_labels(
        bazel,
        worktree,
        timeout,
        &format!("kind('test_suite', {universe_expr})"),
    )?
    .into_iter()
    .collect();
    let manual_targets: HashSet<String> = query_labels(
        bazel,
        worktree,
        timeout,
        &format!("attr('tags', '\\bmanual\\b', {universe_expr})"),
    )?
    .into_iter()
    .collect();
    let mut explicit_suite_tests: HashSet<String> = HashSet::new();
    for term in &universe_terms {
        let trimmed = term.trim();
        if trimmed.is_empty()
            || trimmed.ends_with("/...")
            || trimmed.ends_with(":all")
            || trimmed.ends_with(":*")
        {
            continue;
        }
        explicit_suite_tests.extend(query_labels(
            bazel,
            worktree,
            timeout,
            &format!("tests({trimmed})"),
        )?);
    }

    let mut out = HashMap::with_capacity(changes.len());
    for (id, paths) in changes {
        let res = analyze_single_bazel_change(
            bazel,
            worktree,
            timeout,
            &universe_expr,
            &barrier_globs,
            &module_files,
            &barrier_targets,
            &always_verify,
            &ignore_affected,
            &test_suites,
            &manual_targets,
            &explicit_suite_tests,
            paths,
        )?;
        out.insert(id.clone(), res);
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn analyze_single_bazel_change(
    bazel: &str,
    worktree: &Path,
    timeout: u64,
    universe_expr: &str,
    barrier_globs: &GlobSet,
    module_files: &HashSet<String>,
    barrier_targets: &HashSet<String>,
    always_verify: &BTreeSet<String>,
    ignore_affected: &HashSet<String>,
    test_suites: &HashSet<String>,
    manual_targets: &HashSet<String>,
    explicit_suite_tests: &HashSet<String>,
    paths: &[String],
) -> Result<ItemImpact> {
    if paths.is_empty() {
        return Ok(ItemImpact {
            mode: ImpactMode::Scoped,
            barrier_class: BarrierClass::None,
            reason: None,
            affected: Vec::new(),
            verify: always_verify.iter().cloned().collect(),
        });
    }

    let mut seeds: BTreeSet<String> = BTreeSet::new();
    for raw_path in paths {
        let rel = raw_path.trim().trim_start_matches("./");
        if rel.is_empty() {
            continue;
        }
        if barrier_globs.is_match(rel) {
            return Ok(ItemImpact::barrier_with(
                BarrierClass::Structural,
                format!("barrier file changed: {rel}"),
            ));
        }
        if module_files.contains(rel) {
            return Ok(ItemImpact::barrier_with(
                BarrierClass::ModuleRef,
                format!("MODULE.bazel referenced file changed: {rel}"),
            ));
        }

        match resolve_file_seed(bazel, worktree, timeout, rel) {
            Ok(Some(pkg_or_target)) => {
                seeds.insert(pkg_or_target);
            }
            Ok(None) => {
                return Ok(ItemImpact::barrier_with(
                    BarrierClass::Untracked,
                    format!("path outside Bazel targets: {rel}"),
                ));
            }
            Err(err) => {
                return Ok(ItemImpact::barrier_with(
                    BarrierClass::ErrorOrTimeout,
                    format!("seed query failed for {rel}: {err}"),
                ));
            }
        }
    }

    if seeds.is_empty() {
        return Ok(ItemImpact {
            mode: ImpactMode::Scoped,
            barrier_class: BarrierClass::None,
            reason: None,
            affected: Vec::new(),
            verify: always_verify.iter().cloned().collect(),
        });
    }

    let seed_expr = seeds.iter().cloned().collect::<Vec<_>>().join(" ");
    let query = format!("rdeps({universe_expr}, set({seed_expr}))");
    let rows = run_bazel_label_kind_query(bazel, worktree, timeout, &query)?;

    let mut affected = BTreeSet::new();
    let mut verify = always_verify.clone();

    for (kind, label) in rows {
        if barrier_targets.contains(&label) {
            return Ok(ItemImpact::barrier_with(
                BarrierClass::MqBarrierTag,
                format!("reached mq-barrier target: {label}"),
            ));
        }

        if is_file_kind(&kind) {
            continue;
        }

        let is_suite = kind == "test_suite" || test_suites.contains(&label);
        if !is_suite && !ignore_affected.contains(&label) {
            affected.insert(label.clone());
        }

        if is_test_kind(&kind) {
            let include_test =
                !manual_targets.contains(&label) || explicit_suite_tests.contains(&label);
            if include_test && !ignore_affected.contains(&label) {
                verify.insert(label);
            }
        } else if !is_suite
            && !ignore_affected.contains(&label)
            && !manual_targets.contains(&label)
            && is_buildable_kind(&kind)
        {
            verify.insert(label);
        }
    }

    Ok(ItemImpact {
        mode: ImpactMode::Scoped,
        barrier_class: BarrierClass::None,
        reason: None,
        affected: affected.into_iter().collect(),
        verify: verify.into_iter().collect(),
    })
}

fn is_file_kind(kind: &str) -> bool {
    matches!(kind, "source file" | "generated file")
}

fn is_test_kind(kind: &str) -> bool {
    kind.ends_with("_test") || kind.ends_with(" test")
}

fn is_buildable_kind(kind: &str) -> bool {
    !matches!(
        kind,
        "source file"
            | "generated file"
            | "filegroup"
            | "test_suite"
            | "alias"
            | "config_setting"
            | "package_group"
    ) && !kind.ends_with("_flag")
}

fn resolve_file_seed(
    bazel: &str,
    worktree: &Path,
    timeout: u64,
    rel: &str,
) -> Result<Option<String>> {
    if worktree.join(rel).exists() {
        if let Ok(exact) = query_labels_allow_missing(bazel, worktree, timeout, rel)? {
            if let Some(first) = exact.into_iter().next() {
                return Ok(Some(first));
            }
        }
    }
    if let Some(pkg) = nearest_nonroot_pkg(worktree, rel) {
        return Ok(Some(format!("{pkg}:*")));
    }
    Ok(None)
}

fn nearest_nonroot_pkg(worktree: &Path, rel: &str) -> Option<String> {
    let mut cur = Path::new(rel).parent()?;
    while let Some(dir) = cur.to_str() {
        if dir.is_empty() || dir == "." {
            break;
        }
        let abs = worktree.join(dir);
        if abs.join("BUILD.bazel").is_file() || abs.join("BUILD").is_file() {
            return Some(format!("//{}", dir.replace('\\', "/")));
        }
        cur = match cur.parent() {
            Some(p) => p,
            None => break,
        };
    }
    None
}

fn query_labels(bazel: &str, worktree: &Path, timeout: u64, expr: &str) -> Result<HashSet<String>> {
    let out = exec_with_timeout(
        bazel,
        &["query", "--noshow_progress", expr],
        worktree,
        timeout,
        None,
    )?;
    if out.timed_out {
        bail!("bazel query timed out after {timeout}s: {expr}");
    }
    if out.code != Some(0) {
        let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
        bail!("bazel query `{expr}` failed (exit {:?}): {err}", out.code);
    }
    let text = String::from_utf8_lossy(&out.stdout);
    Ok(text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && l.starts_with("//"))
        .map(ToOwned::to_owned)
        .collect())
}

fn query_labels_allow_missing(
    bazel: &str,
    worktree: &Path,
    timeout: u64,
    expr: &str,
) -> Result<Result<Vec<String>, ()>> {
    let out = exec_with_timeout(
        bazel,
        &["query", "--noshow_progress", expr],
        worktree,
        timeout,
        None,
    )?;
    if out.timed_out {
        bail!("bazel query timed out after {timeout}s: {expr}");
    }
    if out.code != Some(0) {
        return Ok(Err(()));
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let labels: Vec<String> = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    Ok(Ok(labels))
}

fn run_bazel_label_kind_query(
    bazel: &str,
    worktree: &Path,
    timeout: u64,
    expr: &str,
) -> Result<Vec<(String, String)>> {
    let res = exec_with_timeout(
        bazel,
        &["query", "--noshow_progress", "--output=label_kind", expr],
        worktree,
        timeout,
        None,
    )?;
    if res.timed_out {
        bail!("bazel query timed out after {timeout}s: {expr}");
    }
    if res.code != Some(0) {
        let err = String::from_utf8_lossy(&res.stderr).trim().to_string();
        bail!("bazel query `{expr}` failed (exit {:?}): {err}", res.code);
    }
    let text = String::from_utf8_lossy(&res.stdout);
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        // Format: "<kind> rule //pkg:name" OR "source file //pkg:file"
        if let Some((kind, label)) = line.rsplit_once(' ') {
            let kind = kind.strip_suffix(" rule").unwrap_or(kind).trim();
            if label.starts_with("//") {
                out.push((kind.to_string(), label.to_string()));
            }
        }
    }
    Ok(out)
}

struct CmdOutput {
    code: Option<i32>,
    timed_out: bool,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

fn exec_with_timeout(
    program: &str,
    args: &[&str],
    worktree: &Path,
    timeout_secs: u64,
    stdin_bytes: Option<&[u8]>,
) -> Result<CmdOutput> {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(worktree)
        .stdin(if stdin_bytes.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
    }

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn '{program}'"))?;

    if let Some(bytes) = stdin_bytes {
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(bytes);
        }
    }

    let stdout_handle = child.stdout.take().map(|mut r| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut r, &mut buf);
            buf
        })
    });
    let stderr_handle = child.stderr.take().map(|mut r| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut r, &mut buf);
            buf
        })
    });

    let deadline = Instant::now() + Duration::from_secs(timeout_secs.max(1));
    let mut timed_out = false;
    let mut exit_code = None;
    loop {
        if let Some(status) = child.try_wait()? {
            exit_code = status.code();
            break;
        }
        if Instant::now() >= deadline {
            timed_out = true;
            kill_group(&mut child);
            let _ = child.wait();
            break;
        }
        std::thread::sleep(Duration::from_millis(15));
    }

    let stdout = stdout_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    Ok(CmdOutput {
        code: exit_code,
        timed_out,
        stdout,
        stderr,
    })
}

#[cfg(unix)]
fn kill_group(child: &mut std::process::Child) {
    let pgid = child.id() as libc::pid_t;
    unsafe {
        libc::kill(-pgid, libc::SIGTERM);
    }
    std::thread::sleep(Duration::from_millis(100));
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
    }
}

#[cfg(not(unix))]
fn kill_group(child: &mut std::process::Child) {
    let _ = child.kill();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independence_detects_disjoint_vs_overlapping_vs_barrier() {
        let site = ItemImpact {
            mode: ImpactMode::Scoped,
            barrier_class: BarrierClass::None,
            reason: None,
            affected: vec!["//site:site_bundle".into(), "//site:smoke_test".into()],
            verify: vec![
                "//site:site_bundle".into(),
                "//site:smoke_test".into(),
                "//crates/starlift-audit:repo_legal_audit_test".into(),
            ],
        };
        let win32 = ItemImpact {
            mode: ImpactMode::Scoped,
            barrier_class: BarrierClass::None,
            reason: None,
            affected: vec!["//crates/win32-host:win32_host_test".into()],
            verify: vec![
                "//crates/win32-host:win32_host_test".into(),
                "//crates/starlift-audit:repo_legal_audit_test".into(),
            ],
        };
        // Universal audit is only in `verify`, NOT `affected`, so site vs win32 are independent!
        assert!(are_independent(
            &["site/index.html".into()],
            &site,
            &["crates/win32-host/src/gdi.rs".into()],
            &win32,
        ));

        // Same file edit => not independent even if affected sets were artificially empty.
        assert!(!are_independent(
            &["site/index.html".into()],
            &site,
            &["site/index.html".into()],
            &win32,
        ));

        // Shared affected target => coupled.
        let common = ItemImpact {
            mode: ImpactMode::Scoped,
            barrier_class: BarrierClass::None,
            reason: None,
            affected: vec![
                "//crates/starlift-common:starlift_common".into(),
                "//crates/win32-host:win32_host_test".into(),
            ],
            verify: vec![],
        };
        let d = overlap_detail(
            &["crates/common/src/lib.rs".into()],
            &common,
            &["crates/win32-host/src/gdi.rs".into()],
            &win32,
        );
        assert!(!d.independent);
        assert_eq!(d.overlapping_affected, vec!["//crates/win32-host:win32_host_test"]);

        // Barrier => never independent.
        let bar = ItemImpact::barrier("BUILD.bazel changed");
        assert!(!are_independent(&["a".into()], &bar, &["b".into()], &site));
    }

    #[test]
    fn extract_module_bazel_paths_finds_referenced_files() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(
            tmp.path().join("MODULE.bazel"),
            r#"
crate.from_cargo(
    cargo_lockfile = "//:Cargo.lock",
    manifests = ["//:Cargo.toml"],
)
patches = ["//rbe:khronos_api_hermetic_paths.patch"]
"#,
        )
        .unwrap();
        let found = extract_module_bazel_paths(tmp.path());
        assert_eq!(
            found,
            vec![
                "Cargo.lock",
                "Cargo.toml",
                "rbe/khronos_api_hermetic_paths.patch"
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn external_cmd_fails_closed_on_error_and_timeout() {
        let tmp = tempfile::tempdir().unwrap();
        let changes = vec![("a".into(), vec!["src/lib.rs".into()])];
        let fail_cfg = ImpactConfig {
            cmd: Some("exit 2".into()),
            ..Default::default()
        };
        let res = analyze_batch(&fail_cfg, tmp.path(), "deadbeef", &changes);
        assert_eq!(res["a"].mode, ImpactMode::Barrier);
        assert_eq!(res["a"].barrier_class, BarrierClass::ErrorOrTimeout);

        let timeout_cfg = ImpactConfig {
            cmd: Some("sleep 3".into()),
            timeout_secs: 1,
            ..Default::default()
        };
        let res2 = analyze_batch(&timeout_cfg, tmp.path(), "deadbeef", &changes);
        assert_eq!(res2["a"].mode, ImpactMode::Barrier);
        assert_eq!(res2["a"].barrier_class, BarrierClass::ErrorOrTimeout);
    }

    #[cfg(unix)]
    #[test]
    fn bazel_driver_handles_tags_manual_suites_bzl_and_label_kind_with_shim() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let wt = tmp.path();
        fs::create_dir_all(wt.join("site")).unwrap();
        fs::create_dir_all(wt.join("crates/common")).unwrap();
        fs::create_dir_all(wt.join("rbe")).unwrap();
        fs::write(wt.join("MODULE.bazel"), r#"manifests = ["//:Cargo.toml"]"#).unwrap();
        fs::write(wt.join("site/BUILD.bazel"), "").unwrap();
        fs::write(wt.join("site/index.html"), "<html/>").unwrap();
        fs::write(wt.join("crates/common/BUILD.bazel"), "").unwrap();
        fs::write(wt.join("crates/common/foo.rs"), "").unwrap();
        fs::write(wt.join("crates/common/tag_trigger.rs"), "").unwrap();
        fs::write(wt.join("rbe/macros.bzl"), "").unwrap();

        let shim = wt.join("fake-bazel.sh");
        fs::write(
            &shim,
            r#"#!/usr/bin/env sh
set -eu
expr=""
for a in "$@"; do
  case "$a" in
    query|--noshow_progress|--output=label_kind) ;;
    *) expr="$a" ;;
  esac
done
case "$expr" in
  *"mq-barrier"*) echo "//:mq_barrier_inputs" ;;
  *"mq-always-verify"*) echo "//crates/starlift-audit:repo_legal_audit_test" ;;
  *"mq-ignore-affected"*) echo "//:repo_audit_files" ;;
  *"'test_suite'"*) echo "//rbe:verify_matrix" ;;
  *"manual"*)
    echo "//rbe/verify:lockstep_common_test"
    echo "//site:manual_helper"
    echo "//site:catalog_live_test"
    ;;
  "tests(//rbe:verify_matrix)")
    echo "//rbe/verify:lockstep_common_test"
    ;;
  "site/index.html") echo "//site:index.html" ;;
  "crates/common/foo.rs") echo "//crates/common:foo.rs" ;;
  "crates/common/tag_trigger.rs") echo "//crates/common:tag_trigger.rs" ;;
  *"//site:index.html"*)
    echo "source file //site:index.html"
    echo "filegroup rule //:repo_audit_files"
    echo "sh_test rule //crates/starlift-audit:repo_legal_audit_test"
    echo "js_binary rule //site:site_bundle"
    echo "sh_test rule //site:smoke_test"
    echo "sh_test rule //site:catalog_live_test"
    echo "sh_binary rule //site:manual_helper"
    ;;
  *"//crates/common:foo.rs"*)
    echo "rust_library rule //crates/common:common"
    echo "rust_test rule //rbe/verify:lockstep_common_test"
    echo "test_suite rule //rbe:verify_matrix"
    ;;
  *"//crates/common:tag_trigger.rs"*)
    echo "filegroup rule //:mq_barrier_inputs"
    ;;
esac
"#,
        )
        .unwrap();
        let mut perms = fs::metadata(&shim).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&shim, perms).unwrap();

        let cfg = ImpactConfig {
            driver: Some("bazel".into()),
            bazel_bin: Some(shim.display().to_string()),
            universe: vec!["//...".into(), "//rbe:verify_matrix".into()],
            ..Default::default()
        };

        let changes = vec![
            ("c_site".into(), vec!["site/index.html".into()]),
            ("c_common".into(), vec!["crates/common/foo.rs".into()]),
            ("c_bzl".into(), vec!["rbe/macros.bzl".into()]),
            ("c_cargo".into(), vec!["Cargo.toml".into()]),
            ("c_tag".into(), vec!["crates/common/tag_trigger.rs".into()]),
            ("c_untracked".into(), vec!["random_root_file.txt".into()]),
            ("c_doc_empty".into(), vec![]),
        ];
        let res = analyze_batch(&cfg, wt, "abc", &changes);

        let r_site = &res["c_site"];
        assert_eq!(r_site.mode, ImpactMode::Scoped);
        assert_eq!(r_site.barrier_class, BarrierClass::None);
        // `//site:catalog_live_test` and `//site:manual_helper` are `manual` and NOT in
        // `tests(//rbe:verify_matrix)`, so excluded from `verify`.
        assert_eq!(
            r_site.verify,
            vec![
                "//crates/starlift-audit:repo_legal_audit_test",
                "//site:site_bundle",
                "//site:smoke_test",
            ]
        );

        let r_common = &res["c_common"];
        assert_eq!(r_common.mode, ImpactMode::Scoped);
        // `//rbe/verify:lockstep_common_test` IS `manual` AND inside `tests(//rbe:verify_matrix)`, so included!
        assert!(r_common
            .verify
            .contains(&"//rbe/verify:lockstep_common_test".to_string()));
        assert!(r_common
            .verify
            .contains(&"//crates/common:common".to_string()));

        assert_eq!(res["c_bzl"].mode, ImpactMode::Barrier);
        assert_eq!(res["c_bzl"].barrier_class, BarrierClass::Structural);
        assert_eq!(res["c_cargo"].mode, ImpactMode::Barrier);
        assert_eq!(res["c_cargo"].barrier_class, BarrierClass::ModuleRef);
        assert_eq!(res["c_tag"].mode, ImpactMode::Barrier);
        assert_eq!(res["c_tag"].barrier_class, BarrierClass::MqBarrierTag);
        assert_eq!(res["c_untracked"].mode, ImpactMode::Barrier);
        assert_eq!(res["c_untracked"].barrier_class, BarrierClass::Untracked);
        assert_eq!(res["c_doc_empty"].mode, ImpactMode::Scoped);
        assert_eq!(res["c_doc_empty"].barrier_class, BarrierClass::None);
        assert_eq!(
            res["c_doc_empty"].verify,
            vec!["//crates/starlift-audit:repo_legal_audit_test"]
        );
    }
}
