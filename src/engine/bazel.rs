use anyhow::{bail, Context, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::Command;

use crate::core::impact::{BarrierClass, ImpactMode, ItemImpact};
use crate::engine::config::ImpactConfig;
use crate::engine::impact::{
    barrier_all, record_impact_fallback, run_bazel_delta_typed, ImpactAnalyzer, ImpactChange,
    ImpactFallbackReason,
};
use crate::engine::lock::MqPaths;
use crate::engine::proc::run_isolated;
use crate::engine::runner::HarvestedSummary;

/// Bazel `query` (`rdeps` + `mq-barrier` + `MODULE.bazel`) impact analyzer with zero-Bazel
/// `SKR1` reverse-index fast path.
#[derive(Debug, Clone)]
pub struct BazelImpactAnalyzer {
    cfg: ImpactConfig,
}

impl BazelImpactAnalyzer {
    pub fn new(cfg: ImpactConfig) -> Self {
        Self { cfg }
    }
}

impl ImpactAnalyzer for BazelImpactAnalyzer {
    fn name(&self) -> &'static str {
        "bazel"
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

        // Fast path: if a SKY5/SKR1 reverse index exists under `<git-common-dir>/mq/cache`
        // (or `analysis-cache/base/*`) and `bazel-delta` is available, resolve the entire batch
        // with ZERO Bazel invocations and ZERO SKY5 eviction!
        match try_analyze_via_skr1(&self.cfg, worktree, base_sha, changes) {
            Ok(map) => return map,
            Err(ImpactFallbackReason::Skr1IndexNotFound) => {}
            Err(reason) if reason.is_timeout() => {
                // Never pile a second `bazel query` onto the same server after a timeout.
                record_impact_fallback(worktree, "bazel-skr1", &reason);
                return barrier_all(
                    &pairs,
                    BarrierClass::ErrorOrTimeout,
                    format!("skr1 impact fallback ({}): {reason}", reason.kind_slug()),
                );
            }
            Err(reason) => {
                record_impact_fallback(worktree, "bazel-skr1", &reason);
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

pub(crate) fn git_common_dir_for_worktree(worktree: &Path) -> Option<std::path::PathBuf> {
    let common_out = Command::new("git")
        .current_dir(worktree)
        .args(["rev-parse", "--git-common-dir"])
        .output()
        .ok()?;
    if !common_out.status.success() {
        return None;
    }
    let raw_common = String::from_utf8_lossy(&common_out.stdout).trim().to_string();
    if raw_common.is_empty() {
        return None;
    }
    let p = std::path::PathBuf::from(&raw_common);
    Some(if p.is_absolute() {
        p
    } else {
        worktree.join(p)
    })
}

pub(crate) fn discover_skr1_for_worktree(worktree: &Path) -> Option<std::path::PathBuf> {
    let common_dir = git_common_dir_for_worktree(worktree)?;
    MqPaths::from_common_dir(&common_dir).latest_skr1_path()
}

/// Attempt zero-Bazel `SKR1` reverse-index impact resolution via `bazel-delta mq-impact`,
/// returning a typed [`ImpactFallbackReason`] (including captured `stderr_snippet`) instead of
/// silent `Option::None`.
pub fn try_analyze_via_skr1(
    cfg: &ImpactConfig,
    worktree: &Path,
    base_sha: &str,
    changes: &[ImpactChange],
) -> std::result::Result<HashMap<String, ItemImpact>, ImpactFallbackReason> {
    let explicit_skr1 = std::env::var("MQ_SKR1_PATH")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(std::path::PathBuf::from);
    if explicit_skr1.is_none() && discover_skr1_for_worktree(worktree).is_none() {
        return Err(ImpactFallbackReason::Skr1IndexNotFound);
    }
    run_bazel_delta_typed(
        cfg,
        worktree,
        base_sha,
        changes,
        explicit_skr1.as_deref(),
        true,
    )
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
        reviewer_family: None,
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
            fast_lane: false,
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
            fast_lane: false,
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
        fast_lane: false,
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
            driver: Some(crate::engine::config::ImpactDriver::Bazel),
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
    fn skr1_fast_path_and_typed_error_timeout_diagnostics() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let wt = tmp.path();
        let st = Command::new("git")
            .args(["init", "-q"])
            .current_dir(wt)
            .status()
            .unwrap();
        assert!(st.success());

        // 1. Cold repo without SKR1 returns typed `Skr1IndexNotFound`.
        let sample_changes = vec![ImpactChange {
            id: "item-1".into(),
            paths: vec!["pkg/lib.rs".into()],
            file_changes: Vec::new(),
        }];
        assert_eq!(
            try_analyze_via_skr1(&ImpactConfig::default(), wt, "abc123", &sample_changes),
            Err(ImpactFallbackReason::Skr1IndexNotFound)
        );

        // 2. Warm SKR1 fast path skips `bazel` completely.
        let skr1_file = wt.join(".git/mq/cache/baselines/latest/main-default/rdeps.skr1");
        fs::create_dir_all(skr1_file.parent().unwrap()).unwrap();
        fs::write(&skr1_file, b"SKR1-stub").unwrap();
        fs::create_dir_all(wt.join(".git/mq/logs")).unwrap();

        let ok_shim = wt.join("ok-bazel-delta.sh");
        fs::write(
            &ok_shim,
            r#"#!/bin/sh
set -eu
cat >/dev/null
printf '{"schema_version":1,"results":{"item-1":{"mode":"scoped","affected":["//pkg:lib","//pkg:test"],"verify":["//pkg:test"]}}}\n'
"#,
        )
        .unwrap();
        fs::set_permissions(&ok_shim, fs::Permissions::from_mode(0o755)).unwrap();

        let ok_cfg = ImpactConfig {
            driver: Some(crate::engine::config::ImpactDriver::Bazel),
            bazel_bin: Some(wt.join("does-not-exist-bazel").display().to_string()),
            bazel_delta_bin: Some(ok_shim.display().to_string()),
            ..Default::default()
        };
        let res = BazelImpactAnalyzer::new(ok_cfg).analyze_batch_changes(wt, "abc123", &sample_changes);
        assert_eq!(res["item-1"].mode, ImpactMode::Scoped);
        assert_eq!(res["item-1"].verify, vec!["//pkg:test"]);

        // 3. Non-zero exit surfaces typed `NonZeroExit` + stderr snippet AND logs fallback event!
        let err_shim = wt.join("err-bazel-delta.sh");
        fs::write(
            &err_shim,
            r#"#!/bin/sh
cat >/dev/null
echo "corrupt SKR1 header magic at offset 0" >&2
exit 7
"#,
        )
        .unwrap();
        fs::set_permissions(&err_shim, fs::Permissions::from_mode(0o755)).unwrap();
        let err_cfg = ImpactConfig {
            driver: Some(crate::engine::config::ImpactDriver::Bazel),
            bazel_bin: Some(wt.join("does-not-exist-bazel").display().to_string()),
            bazel_delta_bin: Some(err_shim.display().to_string()),
            ..Default::default()
        };
        let typed_err = try_analyze_via_skr1(&err_cfg, wt, "abc123", &sample_changes).unwrap_err();
        match &typed_err {
            ImpactFallbackReason::NonZeroExit {
                exit_code,
                stderr_snippet,
                ..
            } => {
                assert_eq!(*exit_code, Some(7));
                assert!(
                    stderr_snippet.contains("corrupt SKR1 header magic"),
                    "stderr_snippet={stderr_snippet}"
                );
            }
            other => panic!("expected NonZeroExit, got {other:?}"),
        }
        let _ = BazelImpactAnalyzer::new(err_cfg).analyze_batch_changes(wt, "abc123", &sample_changes);
        let current_log = fs::read_to_string(wt.join(".git/mq/logs/current.log")).unwrap();
        assert!(
            current_log.contains("non_zero_exit")
                && current_log.contains("corrupt SKR1 header magic"),
            "current_log={current_log}"
        );
        let events_raw = fs::read_to_string(wt.join(".git/mq/events.jsonl")).unwrap();
        assert!(
            events_raw.contains("impact_fallback")
                && events_raw.contains("corrupt SKR1 header magic"),
            "events_raw={events_raw}"
        );

        // 4. Timeout sends SIGINT first, surfaces typed `TimedOut` + stderr snippet, and skips second Bazel query pileup!
        let sigint_marker = wt.join("got-sigint.txt");
        let slow_shim = wt.join("slow-bazel-delta.sh");
        fs::write(
            &slow_shim,
            format!(
                r#"#!/bin/sh
trap 'echo sigint > "{}"; exit 130' INT
cat >/dev/null
echo "stalled waiting on remote skycache lock" >&2
sleep 30
"#,
                sigint_marker.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&slow_shim, fs::Permissions::from_mode(0o755)).unwrap();
        let bazel_called_marker = wt.join("bazel-called.txt");
        let spy_bazel = wt.join("spy-bazel.sh");
        fs::write(
            &spy_bazel,
            format!(
                "#!/bin/sh\necho called > \"{}\"\nexit 0\n",
                bazel_called_marker.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&spy_bazel, fs::Permissions::from_mode(0o755)).unwrap();

        let slow_cfg = ImpactConfig {
            driver: Some(crate::engine::config::ImpactDriver::Bazel),
            bazel_bin: Some(spy_bazel.display().to_string()),
            bazel_delta_bin: Some(slow_shim.display().to_string()),
            timeout_secs: 1,
            ..Default::default()
        };
        let timeout_map =
            BazelImpactAnalyzer::new(slow_cfg).analyze_batch_changes(wt, "abc123", &sample_changes);
        assert!(
            sigint_marker.is_file(),
            "expected SIGINT to be delivered first to child process group"
        );
        assert!(
            !bazel_called_marker.exists(),
            "must NOT pile a second bazel query after SKR1/bazel-delta timeout"
        );
        assert_eq!(timeout_map["item-1"].mode, ImpactMode::Barrier);
        assert_eq!(
            timeout_map["item-1"].barrier_class,
            BarrierClass::ErrorOrTimeout
        );
        let reason_str = timeout_map["item-1"].reason.as_deref().unwrap_or("");
        assert!(
            reason_str.contains("timed_out")
                && reason_str.contains("stalled waiting on remote skycache lock"),
            "reason_str={reason_str}"
        );
    }
}
