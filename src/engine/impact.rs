use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

pub use crate::core::impact::{
    are_independent, overlap_detail, BarrierClass, FullVerifyReason, ImpactMode, ImpactSummary,
    ItemImpact, NonEmptyTargets, OverlapDetail, VerifyPlan, VerifyPlanMode,
};
use crate::core::state::EventRecord;
use crate::engine::config::{ImpactConfig, ImpactDriver};
use crate::engine::lock::MqPaths;
use crate::engine::metrics::{self, now_unix, MetricsEvent};
use crate::engine::proc::{run_isolated, run_json_plugin};
use crate::engine::store::append_event;

pub use crate::engine::bazel::extract_module_bazel_paths;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImpactFileChange {
    pub status: String,
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactChange {
    pub id: String,
    pub paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_changes: Vec<ImpactFileChange>,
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

/// Typed diagnostic reason explaining why an `SKR1` or `bazel-delta mq-impact` invocation
/// could not satisfy an impact request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ImpactFallbackReason {
    /// No `rdeps.skr1{,.zst}` baseline exists yet under `<git-common-dir>/mq/cache` or `analysis-cache`.
    Skr1IndexNotFound,
    /// Configured or default driver binary was missing or not executable.
    BinaryNotFound {
        binary: String,
        detail: String,
    },
    /// Failed spawning the driver binary subprocess.
    BinarySpawnFailed {
        binary: String,
        error: String,
    },
    /// Failed serializing or writing `ImpactRequest` JSON to child stdin.
    RequestIoFailed {
        error: String,
    },
    /// Subprocess exceeded `timeout_secs` (process group signalled `SIGINT` -> `SIGTERM` -> `SIGKILL`).
    TimedOut {
        binary: String,
        timeout_secs: u64,
        stderr_snippet: String,
    },
    /// Subprocess exited with a non-zero status code.
    NonZeroExit {
        binary: String,
        exit_code: Option<i32>,
        stderr_snippet: String,
    },
    /// Subprocess stdout was not valid `ImpactResponse` JSON.
    InvalidJson {
        error: String,
        stdout_snippet: String,
        stderr_snippet: String,
    },
    /// Subprocess returned an unsupported `schema_version`.
    UnsupportedSchema {
        schema_version: u32,
        stderr_snippet: String,
    },
    /// Subprocess omitted one or more requested change IDs from `results`.
    MissingChangeResults {
        missing_ids: Vec<String>,
        stderr_snippet: String,
    },
}

impl ImpactFallbackReason {
    pub fn kind_slug(&self) -> &'static str {
        match self {
            Self::Skr1IndexNotFound => "skr1_index_not_found",
            Self::BinaryNotFound { .. } => "binary_not_found",
            Self::BinarySpawnFailed { .. } => "binary_spawn_failed",
            Self::RequestIoFailed { .. } => "request_io_failed",
            Self::TimedOut { .. } => "timed_out",
            Self::NonZeroExit { .. } => "non_zero_exit",
            Self::InvalidJson { .. } => "invalid_json",
            Self::UnsupportedSchema { .. } => "unsupported_schema",
            Self::MissingChangeResults { .. } => "missing_change_results",
        }
    }

    pub fn is_timeout(&self) -> bool {
        matches!(self, Self::TimedOut { .. })
    }

    pub fn stderr_snippet(&self) -> Option<&str> {
        match self {
            Self::TimedOut { stderr_snippet, .. }
            | Self::NonZeroExit { stderr_snippet, .. }
            | Self::InvalidJson { stderr_snippet, .. }
            | Self::UnsupportedSchema { stderr_snippet, .. }
            | Self::MissingChangeResults { stderr_snippet, .. } => Some(stderr_snippet.as_str()),
            _ => None,
        }
    }
}

impl fmt::Display for ImpactFallbackReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Skr1IndexNotFound => write!(f, "no SKR1 reverse index baseline found"),
            Self::BinaryNotFound { binary, detail } => {
                write!(f, "driver binary '{binary}' not resolvable: {detail}")
            }
            Self::BinarySpawnFailed { binary, error } => {
                write!(f, "failed spawning '{binary} mq-impact': {error}")
            }
            Self::RequestIoFailed { error } => {
                write!(f, "failed writing ImpactRequest payload: {error}")
            }
            Self::TimedOut {
                binary,
                timeout_secs,
                stderr_snippet,
            } => {
                if stderr_snippet.is_empty() {
                    write!(f, "'{binary} mq-impact' timed out after {timeout_secs}s")
                } else {
                    write!(
                        f,
                        "'{binary} mq-impact' timed out after {timeout_secs}s (stderr: {stderr_snippet})"
                    )
                }
            }
            Self::NonZeroExit {
                binary,
                exit_code,
                stderr_snippet,
            } => {
                if stderr_snippet.is_empty() {
                    write!(f, "'{binary} mq-impact' exited with {exit_code:?}")
                } else {
                    write!(
                        f,
                        "'{binary} mq-impact' exited with {exit_code:?} (stderr: {stderr_snippet})"
                    )
                }
            }
            Self::InvalidJson {
                error,
                stdout_snippet,
                stderr_snippet,
            } => write!(
                f,
                "invalid JSON response from bazel-delta mq-impact ({error}); stdout='{stdout_snippet}' stderr='{stderr_snippet}'"
            ),
            Self::UnsupportedSchema {
                schema_version,
                stderr_snippet,
            } => {
                if stderr_snippet.is_empty() {
                    write!(f, "unsupported impact schema_version {schema_version}")
                } else {
                    write!(
                        f,
                        "unsupported impact schema_version {schema_version} (stderr: {stderr_snippet})"
                    )
                }
            }
            Self::MissingChangeResults {
                missing_ids,
                stderr_snippet,
            } => {
                let ids = missing_ids.join(", ");
                if stderr_snippet.is_empty() {
                    write!(f, "missing impact results for [{ids}]")
                } else {
                    write!(
                        f,
                        "missing impact results for [{ids}] (stderr: {stderr_snippet})"
                    )
                }
            }
        }
    }
}

pub(crate) fn bounded_snippet(bytes: &[u8], max_chars: usize) -> String {
    let raw = String::from_utf8_lossy(bytes);
    let collapsed: String = raw
        .trim()
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join(" | ");
    if collapsed.chars().count() <= max_chars {
        collapsed
    } else {
        let mut out: String = collapsed.chars().take(max_chars).collect();
        out.push('…');
        out
    }
}

/// Check whether `path` exists, is a regular file (following symlinks), and is executable.
pub fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Resolve and validate an executable driver binary (`bazel-delta` or `bazel`), honoring explicit
/// config overrides, environment overrides, `PATH`, sibling executable dir, and `~/.cargo/bin` /
/// `~/.local/bin` (failing loudly when an explicit path override is missing or non-executable).
pub fn resolve_driver_binary(
    explicit_cfg: Option<&str>,
    env_keys: &[&str],
    default_name: &str,
    check_home_bins: bool,
) -> std::result::Result<PathBuf, String> {
    let resolve_candidate = |spec: &str, source: &str| -> std::result::Result<PathBuf, String> {
        let p = Path::new(spec);
        if spec.contains('/') || spec.contains('\\') || p.is_absolute() {
            if !p.exists() {
                return Err(format!("{source} '{spec}' does not exist"));
            }
            if !is_executable_file(p) {
                return Err(format!("{source} '{spec}' is not an executable file"));
            }
            return Ok(p.to_path_buf());
        }
        let bin_names: Vec<String> = if cfg!(windows) && !spec.ends_with(".exe") {
            vec![format!("{spec}.exe"), spec.to_string()]
        } else {
            vec![spec.to_string()]
        };
        if let Some(path_var) = std::env::var_os("PATH") {
            for dir in std::env::split_paths(&path_var) {
                for name in &bin_names {
                    let cand = dir.join(name);
                    if is_executable_file(&cand) {
                        return Ok(cand);
                    }
                }
            }
        }
        if check_home_bins {
            if let Ok(exe) = std::env::current_exe() {
                if let Some(dir) = exe.parent() {
                    for name in &bin_names {
                        let sibling = dir.join(name);
                        if is_executable_file(&sibling) {
                            return Ok(sibling);
                        }
                    }
                }
            }
            if let Ok(home) = std::env::var("HOME") {
                let home_dir = PathBuf::from(home);
                for rel in [".cargo/bin", ".local/bin", "/opt/homebrew/bin", "/usr/local/bin"] {
                    let base = if rel.starts_with('/') {
                        PathBuf::from(rel)
                    } else {
                        home_dir.join(rel)
                    };
                    for name in &bin_names {
                        let cand = base.join(name);
                        if is_executable_file(&cand) {
                            return Ok(cand);
                        }
                    }
                }
            }
        }
        Err(format!(
            "{source} '{spec}' not found on PATH{}",
            if check_home_bins {
                " (or ~/.cargo/bin, ~/.local/bin)"
            } else {
                ""
            }
        ))
    };

    if let Some(cfg_val) = explicit_cfg.map(str::trim).filter(|s| !s.is_empty()) {
        return resolve_candidate(cfg_val, "configured binary");
    }
    for key in env_keys {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return resolve_candidate(trimmed, &format!("${key}"));
            }
        }
    }
    resolve_candidate(default_name, "default binary")
}

/// Surface a non-cold `ImpactFallbackReason` into `<git-common-dir>/mq/logs/current.log`,
/// `events.jsonl`, and `metrics.jsonl` so SKR1 / `bazel-delta` degradation is never silent.
pub(crate) fn record_impact_fallback(
    worktree: &Path,
    driver: &str,
    reason: &ImpactFallbackReason,
) {
    if matches!(reason, ImpactFallbackReason::Skr1IndexNotFound) {
        return;
    }
    let Some(common_dir) = crate::engine::bazel::git_common_dir_for_worktree(worktree) else {
        return;
    };
    let paths = MqPaths::from_common_dir(&common_dir);
    if !paths.root.is_dir() {
        return;
    }
    let line = format!(
        "[git-mq] impact fallback (driver={driver}, kind={}): {reason}\n",
        reason.kind_slug()
    );
    if paths.logs_dir.is_dir() {
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&paths.current_log)
        {
            let _ = f.write_all(line.as_bytes());
        }
    }
    let ts = now_unix();
    let _ = append_event(
        &paths,
        &EventRecord {
            ts,
            kind: "impact_fallback".into(),
            item_id: None,
            slug: None,
            task_id: None,
            state: Some(reason.kind_slug().into()),
            batch_number: None,
            sha: None,
            duration_secs: None,
            detail: Some(format!("driver={driver}: {reason}")),
        },
    );
    let repo_name = common_dir
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
        .unwrap_or("repo")
        .to_string();
    metrics::record(
        &metrics::repo_metrics_path(&paths.root),
        &MetricsEvent::ImpactFallback {
            ts,
            repo: repo_name,
            driver: driver.to_string(),
            reason: reason.kind_slug().to_string(),
        },
    );
}

/// Pluggable build-graph impact analyzer (`cmd`, `bazel-delta`, `bazel`, or fail-closed `barrier`).
pub trait ImpactAnalyzer: Send + Sync {
    fn name(&self) -> &'static str;
    fn analyze_batch(
        &self,
        worktree: &Path,
        base_sha: &str,
        changes: &[(String, Vec<String>)],
    ) -> HashMap<String, ItemImpact>;

    fn analyze_batch_changes(
        &self,
        worktree: &Path,
        base_sha: &str,
        changes: &[ImpactChange],
    ) -> HashMap<String, ItemImpact> {
        let pairs: Vec<(String, Vec<String>)> = changes
            .iter()
            .map(|c| (c.id.clone(), c.paths.clone()))
            .collect();
        self.analyze_batch(worktree, base_sha, &pairs)
    }
}

/// External JSON stdin/stdout `[impact] cmd` analyzer plugin.
#[derive(Debug, Clone)]
pub struct CommandImpactAnalyzer {
    cmd: String,
    timeout_secs: u64,
}

impl ImpactAnalyzer for CommandImpactAnalyzer {
    fn name(&self) -> &'static str {
        "cmd"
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
        match run_external_cmd(
            &self.cmd,
            self.timeout_secs.max(1),
            worktree,
            base_sha,
            changes,
        ) {
            Ok(mut map) => normalize_plugin_results(&mut map, &pairs),
            Err(err) => barrier_all(
                &pairs,
                BarrierClass::ErrorOrTimeout,
                format!("impact cmd failed: {err}"),
            ),
        }
    }
}

/// Built-in single-query `bazel-delta mq-impact` driver (`driver = "bazel-delta"`).
#[derive(Debug, Clone)]
pub struct BazelDeltaImpactAnalyzer {
    cfg: ImpactConfig,
}

impl BazelDeltaImpactAnalyzer {
    pub fn new(cfg: ImpactConfig) -> Self {
        Self { cfg }
    }
}

impl ImpactAnalyzer for BazelDeltaImpactAnalyzer {
    fn name(&self) -> &'static str {
        "bazel-delta"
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
        let explicit_skr1 = std::env::var("MQ_SKR1_PATH")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from);
        match run_bazel_delta_typed(
            &self.cfg,
            worktree,
            base_sha,
            changes,
            explicit_skr1.as_deref(),
            false,
        ) {
            Ok(mut map) => normalize_plugin_results(&mut map, &pairs),
            Err(reason) => {
                record_impact_fallback(worktree, "bazel-delta", &reason);
                barrier_all(
                    &pairs,
                    BarrierClass::ErrorOrTimeout,
                    format!("bazel-delta mq-impact fallback ({}): {reason}", reason.kind_slug()),
                )
            }
        }
    }
}

/// Fail-closed fallback analyzer returning `Barrier` for every item.
#[derive(Debug, Clone)]
pub struct BarrierOnlyAnalyzer {
    reason: String,
}

impl ImpactAnalyzer for BarrierOnlyAnalyzer {
    fn name(&self) -> &'static str {
        "barrier"
    }

    fn analyze_batch(
        &self,
        _worktree: &Path,
        _base_sha: &str,
        changes: &[(String, Vec<String>)],
    ) -> HashMap<String, ItemImpact> {
        if changes.is_empty() {
            return HashMap::new();
        }
        barrier_all(changes, BarrierClass::ErrorOrTimeout, &self.reason)
    }
}

/// Construct the configured `ImpactAnalyzer` (`driver` or `cmd`, or fail-closed `barrier`).
pub fn build_impact_analyzer(cfg: &ImpactConfig) -> Box<dyn ImpactAnalyzer> {
    if let Some(cmd) = cfg.cmd.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        return Box::new(CommandImpactAnalyzer {
            cmd: cmd.to_string(),
            timeout_secs: cfg.timeout_secs.max(1),
        });
    }
    match cfg.driver {
        Some(ImpactDriver::BazelDelta) => Box::new(BazelDeltaImpactAnalyzer::new(cfg.clone())),
        Some(ImpactDriver::Bazel) => {
            Box::new(crate::engine::bazel::BazelImpactAnalyzer::new(cfg.clone()))
        }
        None => Box::new(BarrierOnlyAnalyzer {
            reason: "no [impact] driver or cmd configured".into(),
        }),
    }
}

fn normalize_plugin_results(
    map: &mut HashMap<String, ItemImpact>,
    changes: &[(String, Vec<String>)],
) -> HashMap<String, ItemImpact> {
    for (id, _) in changes {
        let entry = map.entry(id.clone()).or_insert_with(|| {
            ItemImpact::barrier_with(BarrierClass::ErrorOrTimeout, "missing impact result")
        });
        if entry.mode == ImpactMode::Barrier && entry.barrier_class == BarrierClass::None {
            entry.barrier_class = BarrierClass::Structural;
        }
    }
    std::mem::take(map)
}

/// Execute `bazel-delta mq-impact` in an isolated process group (`SIGINT` -> `SIGTERM` -> `SIGKILL`
/// on timeout) and return either parsed results or a structured [`ImpactFallbackReason`] with
/// captured `stderr_snippet` (never silent `Option::None`).
pub fn run_bazel_delta_typed(
    cfg: &ImpactConfig,
    worktree: &Path,
    base_sha: &str,
    changes: &[ImpactChange],
    explicit_skr1: Option<&Path>,
    require_all_ids: bool,
) -> std::result::Result<HashMap<String, ItemImpact>, ImpactFallbackReason> {
    let bin_path = resolve_driver_binary(
        cfg.bazel_delta_bin.as_deref(),
        &["MQ_BAZEL_DELTA_BIN", "GIT_MQ_BAZEL_DELTA_BIN"],
        "bazel-delta",
        true,
    )
    .map_err(|detail| ImpactFallbackReason::BinaryNotFound {
        binary: cfg.effective_bazel_delta_bin().to_string(),
        detail,
    })?;
    let bin_display = bin_path.display().to_string();

    let req = ImpactRequest {
        schema_version: 1,
        base_sha: base_sha.to_string(),
        changes: changes.to_vec(),
    };
    let payload = serde_json::to_vec(&req).map_err(|e| ImpactFallbackReason::RequestIoFailed {
        error: e.to_string(),
    })?;

    let mut cmd = Command::new(&bin_path);
    cmd.arg("mq-impact")
        .arg("--workspacePath")
        .arg(worktree)
        .arg("--bazelPath")
        .arg(cfg.effective_bazel_bin());
    if let Some(skr1) = explicit_skr1 {
        cmd.arg("--skr1").arg(skr1);
    }
    if let Some(q) = cfg
        .bazel_delta_query
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        cmd.arg("--query").arg(q);
    }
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
    for b in &cfg.barrier_paths {
        let trimmed = b.trim();
        if !trimmed.is_empty() {
            cmd.arg("--barrier-path").arg(trimmed);
        }
    }
    cmd.current_dir(worktree);

    let timeout_secs = cfg.timeout_secs.max(1);
    let stem = std::env::temp_dir().join(format!("git-mq-bazel-delta-{}", std::process::id()));
    let out = run_isolated(&mut cmd, &stem, Some(&payload), timeout_secs, false).map_err(|e| {
        ImpactFallbackReason::BinarySpawnFailed {
            binary: bin_display.clone(),
            error: format!("{e:#}"),
        }
    })?;

    let stderr_snippet = bounded_snippet(&out.stderr, 512);
    if out.timed_out {
        return Err(ImpactFallbackReason::TimedOut {
            binary: bin_display,
            timeout_secs,
            stderr_snippet,
        });
    }
    if out.exit_code != Some(0) {
        return Err(ImpactFallbackReason::NonZeroExit {
            binary: bin_display,
            exit_code: out.exit_code,
            stderr_snippet,
        });
    }

    let resp: ImpactResponse = serde_json::from_slice(&out.stdout).map_err(|e| {
        ImpactFallbackReason::InvalidJson {
            error: e.to_string(),
            stdout_snippet: bounded_snippet(&out.stdout, 256),
            stderr_snippet: stderr_snippet.clone(),
        }
    })?;
    if resp.schema_version != 1 {
        return Err(ImpactFallbackReason::UnsupportedSchema {
            schema_version: resp.schema_version,
            stderr_snippet,
        });
    }
    if require_all_ids {
        let missing_ids: Vec<String> = changes
            .iter()
            .filter(|ch| !resp.results.contains_key(&ch.id))
            .map(|ch| ch.id.clone())
            .collect();
        if !missing_ids.is_empty() {
            return Err(ImpactFallbackReason::MissingChangeResults {
                missing_ids,
                stderr_snippet,
            });
        }
    }
    Ok(resp.results)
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
    build_impact_analyzer(cfg).analyze_batch(worktree, base_sha, changes)
}

/// Analyze a batch of candidate changes carrying explicit Git statuses (`M`/`A`/`D`).
pub fn analyze_batch_changes(
    cfg: &ImpactConfig,
    worktree: &Path,
    base_sha: &str,
    changes: &[ImpactChange],
) -> HashMap<String, ItemImpact> {
    if changes.is_empty() {
        return HashMap::new();
    }
    build_impact_analyzer(cfg).analyze_batch_changes(worktree, base_sha, changes)
}

pub(crate) fn barrier_all(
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
    changes: &[ImpactChange],
) -> Result<HashMap<String, ItemImpact>> {
    let req = ImpactRequest {
        schema_version: 1,
        base_sha: base_sha.to_string(),
        changes: changes.to_vec(),
    };
    let stem = std::env::temp_dir().join(format!("git-mq-impact-{}", std::process::id()));
    let resp: ImpactResponse = run_json_plugin(cmd, worktree, &stem, timeout_secs, &req)
        .with_context(|| format!("external impact plugin '{cmd}'"))?;
    if resp.schema_version != 1 {
        bail!("unsupported impact schema_version {}", resp.schema_version);
    }
    Ok(resp.results)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_impact_analyzer_selects_cmd_bazel_or_barrier() {
        assert_eq!(build_impact_analyzer(&ImpactConfig::default()).name(), "barrier");
        assert_eq!(
            build_impact_analyzer(&ImpactConfig {
                driver: Some(ImpactDriver::Bazel),
                ..Default::default()
            })
            .name(),
            "bazel"
        );
        assert_eq!(
            build_impact_analyzer(&ImpactConfig {
                driver: Some(ImpactDriver::BazelDelta),
                ..Default::default()
            })
            .name(),
            "bazel-delta"
        );
        let parsed: crate::engine::config::MqConfig =
            crate::engine::config::MqConfig::parse_toml("[impact]\ndriver = \"bazel_delta\"\n")
                .unwrap();
        assert_eq!(
            build_impact_analyzer(&parsed.impact.unwrap()).name(),
            "bazel-delta"
        );
        assert_eq!(
            build_impact_analyzer(&ImpactConfig {
                cmd: Some("impact-plugin".into()),
                ..Default::default()
            })
            .name(),
            "cmd"
        );
    }

    #[cfg(unix)]
    #[test]
    fn bazel_delta_driver_forwards_flags_parses_v1_and_fails_closed() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let fake_bin = tmp.path().join("fake-bazel-delta");
        let args_dump = tmp.path().join("args.txt");
        let script = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{}\"\ncat > /dev/null\nprintf '{{\"schema_version\":1,\"results\":{{\"a\":{{\"mode\":\"scoped\",\"barrier_class\":\"none\",\"affected\":[\"//pkg:a\"],\"verify\":[\"//pkg:a_test\",\"//audit:all\"]}}}}}}\\n'\n",
            args_dump.display()
        );
        std::fs::write(&fake_bin, script).unwrap();
        std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let cfg = ImpactConfig {
            driver: Some(ImpactDriver::BazelDelta),
            bazel_bin: Some("/usr/local/bin/bazel".into()),
            bazel_delta_bin: Some(fake_bin.to_string_lossy().into_owned()),
            bazel_delta_query: Some("//...:*".into()),
            universe: vec!["//...".into(), "//rbe:verify_matrix".into()],
            always_verify: vec!["//audit:all".into()],
            exclude_affected: vec!["//site:deploy".into()],
            barrier_paths: vec!["rbe/*.sh".into()],
            ..Default::default()
        };
        let changes = vec![
            ("a".into(), vec!["pkg/lib.rs".into()]),
            ("missing".into(), vec!["other/lib.rs".into()]),
        ];
        let res = analyze_batch(&cfg, tmp.path(), "deadbeef", &changes);
        assert_eq!(res["a"].mode, ImpactMode::Scoped);
        assert_eq!(res["a"].affected, vec!["//pkg:a"]);
        assert_eq!(res["a"].verify, vec!["//pkg:a_test", "//audit:all"]);
        assert_eq!(res["missing"].mode, ImpactMode::Barrier);
        assert_eq!(res["missing"].barrier_class, BarrierClass::ErrorOrTimeout);

        let recorded = std::fs::read_to_string(&args_dump).unwrap();
        let argv: Vec<&str> = recorded.lines().collect();
        assert_eq!(argv[0], "mq-impact");
        assert!(argv.windows(2).any(|w| w == ["--bazelPath", "/usr/local/bin/bazel"]));
        assert!(argv.windows(2).any(|w| w == ["--query", "//...:*"]));
        assert!(argv.windows(2).any(|w| w == ["--universe", "//..."]));
        assert!(argv.windows(2).any(|w| w == ["--universe", "//rbe:verify_matrix"]));
        assert!(argv.windows(2).any(|w| w == ["--always-verify", "//audit:all"]));
        assert!(argv.windows(2).any(|w| w == ["--exclude-affected", "//site:deploy"]));
        assert!(argv.windows(2).any(|w| w == ["--barrier-path", "rbe/*.sh"]));

        // Non-existent binary fails closed to Barrier(ErrorOrTimeout) with typed reason.
        let broken_cfg = ImpactConfig {
            driver: Some(ImpactDriver::BazelDelta),
            bazel_delta_bin: Some("/nonexistent/bazel-delta-missing".into()),
            ..Default::default()
        };
        let res_err = analyze_batch(&broken_cfg, tmp.path(), "deadbeef", &changes);
        assert_eq!(res_err["a"].mode, ImpactMode::Barrier);
        assert_eq!(res_err["a"].barrier_class, BarrierClass::ErrorOrTimeout);
        assert!(
            res_err["a"]
                .reason
                .as_deref()
                .unwrap_or("")
                .contains("binary_not_found"),
            "got reason: {:?}",
            res_err["a"].reason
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
}
