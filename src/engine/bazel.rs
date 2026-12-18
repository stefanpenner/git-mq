use anyhow::{bail, Context, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::Command;

use crate::core::impact::{BarrierClass, ImpactMode, ItemImpact};
use crate::engine::config::ImpactConfig;
use crate::engine::impact::{barrier_all, ImpactAnalyzer, ImpactChange, ImpactRequest, ImpactResponse};
use crate::engine::proc::run_isolated;
use crate::engine::runner::HarvestedSummary;

/// Bazel impact analyzer (`bazel-delta mq-impact` single-query fast path with `bazel query` fallback).
#[derive(Debug, Clone)]
pub struct BazelImpactAnalyzer {
    cfg: ImpactConfig,
    require_bazel_delta: bool,
}

impl BazelImpactAnalyzer {
    pub fn new(cfg: ImpactConfig) -> Self {
        Self {
            cfg,
            require_bazel_delta: false,
        }
    }

    pub fn bazel_delta(cfg: ImpactConfig) -> Self {
        Self {
            cfg,
            require_bazel_delta: true,
        }
    }
}

impl ImpactAnalyzer for BazelImpactAnalyzer {
    fn name(&self) -> &'static str {
        if self.require_bazel_delta {
            "bazel-delta"
        } else {
            "bazel"
        }
    }

    fn analyze_batch(
        &self,
        worktree: &Path,
        base_sha: &str,
        changes: &[(String, Vec<String>)],
    ) -> HashMap<String, ItemImpact> {
        let rich: Vec<ImpactChange> = changes
            .iter()
            .map(|(id, paths)| ImpactChange {
                id: id.clone(),
                paths: paths.clone(),
                file_changes: Vec::new(),
            })
            .collect();
        self.analyze_batch_changes(worktree, base_sha, &rich)
    }

    fn analyze_batch_changes(
        &self,
        worktree: &Path,
        base_sha: &str,
        changes: &[ImpactChange],
    ) -> HashMap<String, ItemImpact> {
        if changes.is_empty() {
            return HashMap::new();
        }
        let pairs: Vec<(String, Vec<String>)> = changes
            .iter()
            .map(|c| (c.id.clone(), c.paths.clone()))
            .collect();
        let use_delta = self.require_bazel_delta
            || (self.cfg.bazel_bin.is_none()
                && std::env::var_os("GIT_MQ_NO_BAZEL_DELTA").as_deref()
                    != Some(std::ffi::OsStr::new("1")));
        if use_delta {
            if let Some(delta_bin) = find_bazel_delta_bin() {
                match analyze_with_bazel_delta(&delta_bin, &self.cfg, worktree, base_sha, changes) {
                    DeltaOutcome::Ok(map) => return map,
                    DeltaOutcome::TimedOut(msg) => {
                        // Never pile a second `bazel query` onto the same server after a timeout.
                        return barrier_all(&pairs, BarrierClass::ErrorOrTimeout, msg);
                    }
                    DeltaOutcome::Failed(err) if self.require_bazel_delta => {
                        return barrier_all(
                            &pairs,
                            BarrierClass::ErrorOrTimeout,
                            format!("bazel-delta mq-impact failed: {err}"),
                        );
                    }
                    DeltaOutcome::Failed(_) => {
                        // Fall back cleanly to built-in `bazel query` if an older `bazel-delta`
                        // binary lacks `mq-impact` or fails unexpectedly.
                    }
                }
            } else if self.require_bazel_delta {
                return barrier_all(
                    &pairs,
                    BarrierClass::ErrorOrTimeout,
                    "bazel-delta binary not found on PATH",
                );
            }
        }
        match analyze_bazel_batch(&self.cfg, worktree, &pairs) {
            Ok(map) => map,
            Err(err) => barrier_all(
                &pairs,
                BarrierClass::ErrorOrTimeout,
                format!("bazel impact query failed: {err}"),
            ),
        }
    }
}

fn find_bazel_delta_bin() -> Option<String> {
    let bin_name = if cfg!(windows) {
        "bazel-delta.exe"
    } else {
        "bazel-delta"
    };
    for env_key in ["GIT_MQ_BAZEL_DELTA_BIN", "MQ_BAZEL_DELTA_BIN"] {
        if let Ok(explicit) = std::env::var(env_key) {
            let trimmed = explicit.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(bin_name);
            if candidate.is_file() {
                return Some(candidate.to_string_lossy().into_owned());
            }
        }
    }
    // Prefer a sibling `bazel-delta` next to the running `git-mq` binary (e.g. `~/.cargo/bin/`),
    // so agents with a stripped `PATH` still resolve `bazel-delta` reliably.
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            let sibling = dir.join(bin_name);
            if sibling.is_file() {
                return Some(sibling.to_string_lossy().into_owned());
            }
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        for rel in [".cargo/bin", ".local/bin"] {
            let candidate = std::path::PathBuf::from(&home).join(rel).join(bin_name);
            if candidate.is_file() {
                return Some(candidate.to_string_lossy().into_owned());
            }
        }
    }
    None
}

enum DeltaOutcome {
    Ok(HashMap<String, ItemImpact>),
    TimedOut(String),
    Failed(String),
}

fn analyze_with_bazel_delta(
    delta_bin: &str,
    cfg: &ImpactConfig,
    worktree: &Path,
    base_sha: &str,
    changes: &[ImpactChange],
) -> DeltaOutcome {
    let req = ImpactRequest {
        schema_version: 1,
        base_sha: base_sha.to_string(),
        changes: changes.to_vec(),
    };
    let req_bytes = match serde_json::to_vec(&req) {
        Ok(b) => b,
        Err(e) => return DeltaOutcome::Failed(format!("failed serializing request: {e}")),
    };

    let mut cmd = Command::new(delta_bin);
    cmd.arg("mq-impact")
        .arg("--workspacePath")
        .arg(worktree)
        .arg("--bazelPath")
        .arg(cfg.effective_bazel_bin())
        .current_dir(worktree);

    for u in cfg.effective_universe() {
        let trimmed = u.trim();
        if !trimmed.is_empty() {
            cmd.arg("--universe").arg(trimmed);
        }
    }
    for t in &cfg.always_verify {
        let trimmed = t.trim();
        if !trimmed.is_empty() {
            cmd.arg("--always-verify").arg(trimmed);
        }
    }
    for t in &cfg.exclude_affected {
        let trimmed = t.trim();
        if !trimmed.is_empty() {
            cmd.arg("--exclude-affected").arg(trimmed);
        }
    }
    for p in &cfg.barrier_paths {
        let trimmed = p.trim();
        if !trimmed.is_empty() {
            cmd.arg("--barrier-path").arg(trimmed);
        }
    }

    let timeout = cfg.timeout_secs.max(1);
    let stem = std::env::temp_dir().join(format!("git-mq-bazel-delta-{}", std::process::id()));
    let out = match run_isolated(&mut cmd, &stem, Some(&req_bytes), timeout, false) {
        Ok(o) => o,
        Err(e) => {
            return DeltaOutcome::Failed(format!("failed spawning '{delta_bin} mq-impact': {e}"));
        }
    };
    if out.timed_out {
        return DeltaOutcome::TimedOut(format!("bazel-delta mq-impact timed out after {timeout}s"));
    }
    if out.exit_code != Some(0) {
        let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return DeltaOutcome::Failed(format!(
            "bazel-delta mq-impact failed (exit {:?}): {err}",
            out.exit_code
        ));
    }
    let mut resp: ImpactResponse = match serde_json::from_slice(&out.stdout) {
        Ok(r) => r,
        Err(e) => {
            return DeltaOutcome::Failed(format!(
                "invalid JSON response from bazel-delta mq-impact: {e}"
            ));
        }
    };
    if resp.schema_version != 1 {
        return DeltaOutcome::Failed(format!(
            "unsupported bazel-delta mq-impact schema_version {}",
            resp.schema_version
        ));
    }
    for ch in changes {
        let entry = resp.results.entry(ch.id.clone()).or_insert_with(|| {
            ItemImpact::barrier_with(
                BarrierClass::ErrorOrTimeout,
                "missing bazel-delta impact result",
            )
        });
        if entry.mode == ImpactMode::Barrier && entry.barrier_class == BarrierClass::None {
            entry.barrier_class = BarrierClass::Structural;
        }
    }
    DeltaOutcome::Ok(resp.results)
}

/// Parse Bazel Build Event Protocol JSON lines for passed/failed test & build targets.
pub(crate) fn harvest_bep_summary(summary_path: &Path) -> HarvestedSummary {
    let Ok(file) = File::open(summary_path) else {
        return HarvestedSummary::default();
    };
    let reader = BufReader::new(file);
    let mut failed: BTreeSet<String> = BTreeSet::new();
    let mut passed: BTreeSet<String> = BTreeSet::new();

    for line in reader.lines().map_while(Result::ok) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            continue;
        };
        if let Some(label) = val
            .get("id")
            .and_then(|id| id.get("testSummary"))
            .and_then(|ts| ts.get("label"))
            .and_then(|l| l.as_str())
        {
            match val
                .get("testSummary")
                .and_then(|ts| ts.get("overallStatus"))
                .and_then(|s| s.as_str())
            {
                Some("PASSED") => {
                    passed.insert(label.to_string());
                }
                Some("FAILED") | Some("TIMEOUT") | Some("FLAKY") | Some("FAILED_TO_BUILD") => {
                    failed.insert(label.to_string());
                }
                _ => {}
            }
        } else if let Some(label) = val
            .get("id")
            .and_then(|id| id.get("targetCompleted"))
            .and_then(|tc| tc.get("label"))
            .and_then(|l| l.as_str())
        {
            if let Some(ok) = val
                .get("completed")
                .and_then(|c| c.get("success"))
                .and_then(|s| s.as_bool())
            {
                if ok {
                    passed.insert(label.to_string());
                } else {
                    failed.insert(label.to_string());
                }
            }
        }
    }

    let failed_vec: Vec<String> = failed.iter().cloned().collect();
    let passed_vec: Vec<String> = passed.difference(&failed).cloned().collect();
    let summary = if !failed_vec.is_empty() {
        let preview: Vec<&str> = failed_vec.iter().take(5).map(String::as_str).collect();
        let extra = if failed_vec.len() > 5 {
            format!(" (+{} more)", failed_vec.len() - 5)
        } else {
            String::new()
        };
        Some(format!(
            "{} target(s) failed: {}{}",
            failed_vec.len(),
            preview.join(", "),
            extra
        ))
    } else {
        None
    };

    HarvestedSummary {
        summary,
        failed_targets: failed_vec,
        passed_targets: passed_vec,
        metrics: Default::default(),
    }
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

    let mut exact_seeds: BTreeSet<String> = BTreeSet::new();
    let mut pkg_rule_seeds: BTreeSet<String> = BTreeSet::new();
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
            Ok(Some(FileSeed::Exact(target))) => {
                exact_seeds.insert(target);
            }
            Ok(Some(FileSeed::PackageRules(pkg))) => {
                pkg_rule_seeds.insert(pkg);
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

    if exact_seeds.is_empty() && pkg_rule_seeds.is_empty() {
        return Ok(ItemImpact {
            mode: ImpactMode::Scoped,
            barrier_class: BarrierClass::None,
            reason: None,
            affected: Vec::new(),
            verify: always_verify.iter().cloned().collect(),
        });
    }

    let mut seed_parts: Vec<String> = Vec::new();
    if !exact_seeds.is_empty() {
        let joined = exact_seeds.iter().cloned().collect::<Vec<_>>().join(" ");
        seed_parts.push(format!("set({joined})"));
    }
    for pkg in &pkg_rule_seeds {
        // Seed ONLY rule targets in the package (never exported SourceFiles like Cargo.toml)
        // so adding a new source file does not falsely reach `mq-barrier` inputs.
        seed_parts.push(format!("kind('.* rule', {pkg}:*)"));
    }
    let seed_expr = seed_parts.join(" + ");
    let query = format!("rdeps({universe_expr}, {seed_expr})");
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

enum FileSeed {
    Exact(String),
    PackageRules(String),
}

fn resolve_file_seed(
    bazel: &str,
    worktree: &Path,
    timeout: u64,
    rel: &str,
) -> Result<Option<FileSeed>> {
    if worktree.join(rel).exists() {
        if let Ok(exact) = query_labels_allow_missing(bazel, worktree, timeout, rel)? {
            if let Some(first) = exact.into_iter().next() {
                return Ok(Some(FileSeed::Exact(first)));
            }
        }
    }
    if let Some(pkg) = nearest_nonroot_pkg(worktree, rel) {
        return Ok(Some(FileSeed::PackageRules(pkg)));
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

fn run_bazel_cmd(
    bazel: &str,
    worktree: &Path,
    timeout: u64,
    args: &[&str],
) -> Result<(Option<i32>, Vec<u8>, Vec<u8>)> {
    let mut cmd = Command::new(bazel);
    cmd.args(args).current_dir(worktree);
    let stem = std::env::temp_dir().join(format!("git-mq-bazel-{}", std::process::id()));
    let out = run_isolated(&mut cmd, &stem, None, timeout, false)
        .with_context(|| format!("failed spawning '{bazel}'"))?;
    if out.timed_out {
        bail!("bazel query timed out after {timeout}s: {}", args.join(" "));
    }
    Ok((out.exit_code, out.stdout, out.stderr))
}

fn query_labels(bazel: &str, worktree: &Path, timeout: u64, expr: &str) -> Result<HashSet<String>> {
    let (code, stdout, stderr) =
        run_bazel_cmd(bazel, worktree, timeout, &["query", "--noshow_progress", expr])?;
    if code != Some(0) {
        let err = String::from_utf8_lossy(&stderr).trim().to_string();
        bail!("bazel query `{expr}` failed (exit {:?}): {err}", code);
    }
    let text = String::from_utf8_lossy(&stdout);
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
    let (code, stdout, _stderr) =
        run_bazel_cmd(bazel, worktree, timeout, &["query", "--noshow_progress", expr])?;
    if code != Some(0) {
        return Ok(Err(()));
    }
    let text = String::from_utf8_lossy(&stdout);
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
    let (code, stdout, stderr) = run_bazel_cmd(
        bazel,
        worktree,
        timeout,
        &["query", "--noshow_progress", "--output=label_kind", expr],
    )?;
    if code != Some(0) {
        let err = String::from_utf8_lossy(&stderr).trim().to_string();
        bail!("bazel query `{expr}` failed (exit {:?}): {err}", code);
    }
    let text = String::from_utf8_lossy(&stdout);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::impact::analyze_batch;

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

    #[cfg(unix)]
    #[test]
    fn bazel_delta_driver_invokes_mq_impact_with_json_protocol() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let wt = tmp.path();
        let args_log = wt.join("args.txt");
        let shim = wt.join("fake-bazel-delta.sh");
        fs::write(
            &shim,
            format!(
                r#"#!/usr/bin/env sh
set -eu
printf '%s\n' "$@" > "{}"
cat >/dev/null
cat <<'JSON'
{{"schema_version":1,"results":{{"c1":{{"mode":"scoped","barrier_class":"none","affected":["//crates/vfs:vfs"],"verify":["//crates/vfs:vfs_test","//rbe/verify:win_vfs_test"]}}}}}}
JSON
"#,
                args_log.display()
            ),
        )
        .unwrap();
        let mut perms = fs::metadata(&shim).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&shim, perms).unwrap();

        let cfg = ImpactConfig {
            driver: Some("bazel-delta".into()),
            universe: vec!["//...".into(), "//rbe:verify_matrix".into()],
            always_verify: vec!["//site:smoke_test".into()],
            exclude_affected: vec!["//site:deploy".into()],
            barrier_paths: vec!["custom/**".into()],
            ..Default::default()
        };
        let changes = vec![ImpactChange {
            id: "c1".into(),
            paths: vec!["crates/vfs/src/new_file.rs".into()],
            file_changes: Vec::new(),
        }];
        let res = match analyze_with_bazel_delta(shim.to_str().unwrap(), &cfg, wt, "deadbeef", &changes) {
            DeltaOutcome::Ok(map) => map,
            DeltaOutcome::TimedOut(m) | DeltaOutcome::Failed(m) => panic!("unexpected outcome: {m}"),
        };
        assert_eq!(res["c1"].mode, ImpactMode::Scoped);
        assert_eq!(
            res["c1"].verify,
            vec!["//crates/vfs:vfs_test", "//rbe/verify:win_vfs_test"]
        );
        let recorded = fs::read_to_string(&args_log).unwrap();
        assert!(recorded.contains("mq-impact"));
        assert!(recorded.contains("//rbe:verify_matrix"));
        assert!(recorded.contains("//site:smoke_test"));
        assert!(recorded.contains("//site:deploy"));
        assert!(recorded.contains("custom/**"));
    }

    #[cfg(unix)]
    #[test]
    fn bazel_delta_timeout_sends_sigint_and_skips_second_bazel_query_pileup() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let wt = dir.path();
        let sigint_marker = wt.join("got-sigint.txt");
        let shim = wt.join("slow-bazel-delta.sh");
        fs::write(
            &shim,
            format!(
                r#"#!/bin/sh
trap 'echo sigint > "{}"; exit 130' INT
cat >/dev/null
sleep 30
"#,
                sigint_marker.display()
            ),
        )
        .unwrap();
        let mut perms = fs::metadata(&shim).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&shim, perms).unwrap();

        let cfg = ImpactConfig {
            driver: Some("bazel".into()),
            timeout_secs: 1,
            ..Default::default()
        };
        let changes = vec![ImpactChange {
            id: "c1".into(),
            paths: vec!["crates/a/src/lib.rs".into()],
            file_changes: Vec::new(),
        }];
        let out = analyze_with_bazel_delta(shim.to_str().unwrap(), &cfg, wt, "deadbeef", &changes);
        assert!(
            matches!(out, DeltaOutcome::TimedOut(_)),
            "expected TimedOut so caller skips duplicate analyze_bazel_batch pileup"
        );
        assert!(
            sigint_marker.is_file(),
            "kill_process_group must send SIGINT first so Bazel cancels server RPC cleanly"
        );
    }
}
