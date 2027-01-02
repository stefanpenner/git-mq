use anyhow::{bail, Context, Result};
use globset::Glob;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt;
use std::path::Path;

use crate::core::bisect::BisectMode;
use crate::engine::git::GitRepo;

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MqConfig {
    #[serde(default)]
    pub queue: QueueConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub impact: Option<ImpactConfig>,
    #[serde(default)]
    pub gates: Vec<GateConfig>,
    #[serde(default)]
    pub worktree: WorktreeConfig,
    #[serde(default)]
    pub worktrees: WorktreesConfig,
    #[serde(default)]
    pub hooks: HooksConfig,
    #[serde(default)]
    pub fixer: FixerConfig,
    #[serde(default)]
    pub executor: ExecutorConfig,
}

impl MqConfig {
    /// Parse `.mq.toml` strictly (`deny_unknown_fields` + typed enums) and validate semantic
    /// invariants so typos or conflicting settings fail loudly instead of silently degrading.
    pub fn parse_toml(raw: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(raw)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validate cross-field semantic invariants on a parsed `MqConfig`.
    pub fn validate(&self) -> Result<()> {
        if self.queue.batch_size == 0 {
            bail!("invalid [queue] config: `batch_size` must be >= 1");
        }
        match self.queue.strategy.trim() {
            "cherry-pick" | "ff-only" | "merge" | "squash" => {}
            other => bail!(
                "invalid [queue] `strategy = {:?}` (expected \"cherry-pick\", \"ff-only\", \"merge\", or \"squash\")",
                other
            ),
        }
        match self.queue.bisect.trim().to_ascii_lowercase().as_str() {
            "binary" | "linear" | "none" => {}
            other => bail!(
                "invalid [queue] `bisect = {:?}` (expected \"binary\", \"linear\", or \"none\")",
                other
            ),
        }
        match self.queue.push_policy.trim() {
            "auto" | "approve" => {}
            other => bail!(
                "invalid [queue] `push_policy = {:?}` (expected \"auto\" or \"approve\")",
                other
            ),
        }
        match self.queue.queue_sync.trim().to_ascii_lowercase().as_str() {
            "local" | "remote" => {}
            other => bail!(
                "invalid [queue] `queue_sync = {:?}` (expected \"local\" or \"remote\")",
                other
            ),
        }

        if let Some(ref imp) = self.impact {
            imp.validate()?;
        }

        match self.executor.kind {
            ExecutorKind::Cmd => {
                if self
                    .executor
                    .cmd
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none()
                {
                    bail!("invalid [executor] config: `kind = \"cmd\"` requires non-empty `cmd`");
                }
            }
            ExecutorKind::Local => {
                if self
                    .executor
                    .cmd
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|s| !s.is_empty())
                {
                    bail!(
                        "invalid [executor] config: `cmd` is set while `kind = \"local\"` (set `kind = \"cmd\"` or remove `cmd`)"
                    );
                }
            }
        }

        let mut gate_names: HashSet<&str> = HashSet::new();
        for g in &self.gates {
            if g.name.trim().is_empty() {
                bail!("invalid [[gates]] entry: `name` cannot be empty");
            }
            if g.run.trim().is_empty() {
                bail!("invalid [[gates]] entry '{}': `run` cannot be empty", g.name);
            }
            if !gate_names.insert(g.name.as_str()) {
                bail!("duplicate [[gates]] name '{}'", g.name);
            }
            if g.require_distinct_family && g.summary_format != SummaryFormat::Json {
                bail!("gate '{}' requires a JSON summary for require_distinct_family", g.name);
            }
            for pat in &g.paths {
                Glob::new(pat).with_context(|| {
                    format!("invalid path glob '{pat}' on gate '{}'", g.name)
                })?;
            }
        }
        crate::engine::runner::topo_waves(&self.gates)?;
        Ok(())
    }

    /// Deterministic policy digest over verification-affecting settings (`gates`, `impact`,
    /// `executor`, and `queue.strategy`), bound into [`crate::core::impact::VerifyPlan`].
    pub fn verify_policy_digest(&self) -> String {
        let canonical = serde_json::json!({
            "strategy": &self.queue.strategy,
            "impact": &self.impact,
            "gates": &self.gates,
            "executor": &self.executor,
        });
        let bytes = serde_json::to_vec(&canonical).unwrap_or_default();
        // 64-bit FNV-1a + byte length for fast, deterministic, dependency-free policy fingerprinting.
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in &bytes {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        format!("{h:016x}:{:x}", bytes.len())
    }
}

/// Gate execution backend (`[executor]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutorKind {
    #[default]
    Local,
    Cmd,
}

/// Gate executor backend configuration (`[executor]`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExecutorConfig {
    pub kind: ExecutorKind,
    /// Command executed when `kind = "cmd"` (reads `ExecutorRequestV1` JSON on stdin,
    /// writes `ExecutorResponseV1` JSON on stdout).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cmd: Option<String>,
}

/// Batch ordering policy when `[impact]` is enabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImpactScheduleMode {
    /// Order ready commits by graph impact: small fast-lane batches first, verify-affinity
    /// packing, barrier isolation, anti-starvation, and upstream-before-downstream deps.
    #[default]
    Auto,
    /// Preserve strict priority + FIFO batch ordering (impact still scopes gate verification).
    Fifo,
}

/// Strictly typed built-in dependency-graph driver (`[impact] driver`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ImpactDriver {
    #[serde(rename = "bazel")]
    Bazel,
    #[serde(rename = "bazel-delta", alias = "bazel_delta")]
    BazelDelta,
}

impl ImpactDriver {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bazel => "bazel",
            Self::BazelDelta => "bazel-delta",
        }
    }
}

impl fmt::Display for ImpactDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Optional dependency-graph analyzer configuration (`[impact]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ImpactConfig {
    /// Built-in graph driver (`"bazel"` or `"bazel-delta"`). Mutually exclusive with `cmd`.
    pub driver: Option<ImpactDriver>,
    /// External analyzer command reading stdin JSON v1 and writing stdout JSON v1. Mutually exclusive with `driver`.
    pub cmd: Option<String>,
    /// Bazel query universe patterns (defaults to `["//..."]`).
    pub universe: Vec<String>,
    /// Override path/name for the `bazel` binary (defaults to `"bazel"`).
    pub bazel_bin: Option<String>,
    /// Override path/name for the `bazel-delta` binary when `driver = "bazel-delta"` (defaults to `"bazel-delta"`).
    pub bazel_delta_bin: Option<String>,
    /// Optional Bazel query expression passed via `--query` to `bazel-delta mq-impact`.
    pub bazel_delta_query: Option<String>,
    /// Optional external classifier command (e.g. `carnage classify-diff --base {base} --head {head}`)
    /// that prints `isolated` (or JSON `{"blast_radius":"isolated"}`) to promote a scoped item to `fast_lane`.
    pub classify_cmd: Option<String>,
    /// Extra path globs that force `barrier` mode.
    pub barrier_paths: Vec<String>,
    /// Extra target IDs included in every scoped `verify` set.
    pub always_verify: Vec<String>,
    /// Extra target IDs excluded from pairwise `affected` intersection checks.
    pub exclude_affected: Vec<String>,
    /// Per-analyzer invocation timeout in seconds (fail-closed to `barrier`).
    pub timeout_secs: u64,
    /// Failure fallback policy (`"barrier"`).
    pub on_error: String,
    /// Batch scheduling mode (`"auto"` or `"fifo"`).
    pub schedule: ImpactScheduleMode,
    /// Maximum `verify` target count eligible for SJF fast-lane selection (`0` disables fast lane).
    pub fast_lane_max_targets: usize,
    /// Maximum seconds a barrier/heavy commit may be deferred past faster queued commits (`0` disables).
    pub max_defer_secs: u64,
    /// Maximum consecutive fast-lane overtakes allowed while a heavy batch is in flight (`0` disables cap).
    pub fast_lane_max_overtakes: usize,
}

impl Default for ImpactConfig {
    fn default() -> Self {
        Self {
            driver: None,
            cmd: None,
            universe: Vec::new(),
            bazel_bin: None,
            bazel_delta_bin: None,
            bazel_delta_query: None,
            classify_cmd: None,
            barrier_paths: Vec::new(),
            always_verify: Vec::new(),
            exclude_affected: Vec::new(),
            timeout_secs: 60,
            on_error: "barrier".into(),
            schedule: ImpactScheduleMode::Auto,
            fast_lane_max_targets: 16,
            max_defer_secs: 300,
            fast_lane_max_overtakes: 3,
        }
    }
}

impl ImpactConfig {
    pub fn validate(&self) -> Result<()> {
        let has_cmd = self
            .cmd
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        match (self.driver, has_cmd) {
            (Some(drv), true) => bail!(
                "invalid [impact] config: `driver = \"{}\"` and `cmd` are mutually exclusive; configure either `driver` or `cmd`, not both",
                drv
            ),
            (None, false) => bail!(
                "invalid [impact] config: must specify either `driver = \"bazel\" | \"bazel-delta\"` or non-empty `cmd`"
            ),
            _ => {}
        }
        if !self.on_error.trim().eq_ignore_ascii_case("barrier") {
            bail!(
                "invalid [impact] `on_error = {:?}` (only \"barrier\" fail-closed fallback is supported)",
                self.on_error
            );
        }
        for pat in &self.barrier_paths {
            let trimmed = pat.trim();
            if !trimmed.is_empty() {
                Glob::new(trimmed)
                    .with_context(|| format!("invalid [impact] barrier_paths glob '{trimmed}'"))?;
            }
        }
        Ok(())
    }

    /// Return configured universe patterns, defaulting to `["//..."]`.
    pub fn effective_universe(&self) -> Vec<String> {
        if self.universe.is_empty() {
            vec!["//...".to_string()]
        } else {
            self.universe.clone()
        }
    }

    /// Return the configured Bazel binary name/path.
    pub fn effective_bazel_bin(&self) -> &str {
        self.bazel_bin
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("bazel")
    }

    /// Return the configured `bazel-delta` binary name/path.
    pub fn effective_bazel_delta_bin(&self) -> &str {
        self.bazel_delta_bin
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("bazel-delta")
    }
}

/// Target selection scope for a gate (`full` vs `impact`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateScope {
    #[default]
    Full,
    Impact,
}

/// Summary file format written by a gate at `MQ_SUMMARY_JSON`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SummaryFormat {
    #[default]
    Json,
    BazelBep,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectPushPolicy {
    /// Reject all direct pushes to `(remote, refs/heads/<target_branch>)` except authorized
    /// `git-mq` drainer pushes or idle break-glass (`GIT_MQ_ALLOW_DIRECT_PUSH=1`).
    #[default]
    Block,
    /// Allow direct pushes when no drain is active; block direct pushes while `DrainLock` is held.
    BlockDuringDrain,
    /// Pass through all direct pushes without blocking.
    Allow,
}

impl DirectPushPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Block => "block",
            Self::BlockDuringDrain => "block_during_drain",
            Self::Allow => "allow",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QueueConfig {
    pub remote: String,
    pub target_branch: String,
    pub queue_sync: String,
    pub ref_prefix: String,
    pub failed_prefix: String,
    pub claimed_prefix: String,
    pub batch_size: usize,
    pub adaptive_batch: bool,
    pub strategy: String,
    pub bisect: String,
    pub push_policy: String,
    #[serde(default)]
    pub direct_push: DirectPushPolicy,
    #[serde(default)]
    pub auto_drain: bool,
    pub poll_secs: u64,
    #[serde(default)]
    pub coalesce_secs: u64,
    #[serde(default = "default_max_logs")]
    pub max_logs: usize,
    /// Seconds a quarantined item's submitter owns it before waiters may reap it
    /// (`formal/tla/StackOwnership.tla`). Extended by heartbeats/claims while alive; never revived.
    #[serde(default = "default_owner_ttl_secs")]
    pub owner_ttl_secs: u64,
    /// Opt-in 2-slot speculative pipelining (`formal/tla/SpeculativePipeline.tla`): while Slot A
    /// verifies batch `B1` on `base`, Slot B speculatively verifies newly queued `B2` stacked on
    /// `tip(base + B1)` in `.git/mq/speculative-worktree` and lands immediately if `B1` passes.
    #[serde(default)]
    pub speculative_pipeline: bool,
}

fn default_max_logs() -> usize {
    200
}

fn default_owner_ttl_secs() -> u64 {
    1800
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            remote: "origin".into(),
            target_branch: "auto".into(),
            queue_sync: "local".into(),
            ref_prefix: "refs/mq/queue/".into(),
            failed_prefix: "refs/mq/failed/".into(),
            claimed_prefix: "refs/mq/claimed/".into(),
            batch_size: 4,
            adaptive_batch: true,
            strategy: "cherry-pick".into(),
            bisect: "binary".into(),
            push_policy: "auto".into(),
            direct_push: DirectPushPolicy::Block,
            auto_drain: false,
            poll_secs: 10,
            coalesce_secs: 0,
            max_logs: default_max_logs(),
            owner_ttl_secs: default_owner_ttl_secs(),
            speculative_pipeline: false,
        }
    }
}

impl QueueConfig {
    pub fn bisect_mode(&self) -> BisectMode {
        BisectMode::parse_str(&self.bisect)
    }

    /// True when ephemeral `refs/mq/*` queue/failed/claimed refs should be synced to `remote`.
    /// Default (`queue_sync = "local"`) keeps `refs/mq/*` strictly local (~15 ms submits/claims)
    /// while still fetching and atomically pushing the verified target branch to `remote`.
    pub fn sync_queue_refs(&self) -> bool {
        self.queue_sync.eq_ignore_ascii_case("remote")
    }

    pub fn normalized_ref_prefix(&self) -> String {
        if self.ref_prefix.ends_with('/') {
            self.ref_prefix.clone()
        } else {
            format!("{}/", self.ref_prefix)
        }
    }

    pub fn normalized_failed_prefix(&self) -> String {
        if self.failed_prefix.ends_with('/') {
            self.failed_prefix.clone()
        } else {
            format!("{}/", self.failed_prefix)
        }
    }

    pub fn normalized_claimed_prefix(&self) -> String {
        if self.claimed_prefix.ends_with('/') {
            self.claimed_prefix.clone()
        } else {
            format!("{}/", self.claimed_prefix)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateConfig {
    pub name: String,
    pub run: String,
    #[serde(default)]
    pub needs: Vec<String>,
    #[serde(default)]
    pub paths: Vec<String>,
    #[serde(default)]
    pub scope: GateScope,
    /// Only run impacted targets carrying at least one of these tags (when tag metadata is present).
    #[serde(default)]
    pub include_tags: Vec<String>,
    /// Exclude impacted targets carrying any of these tags (when tag metadata is present).
    #[serde(default)]
    pub exclude_tags: Vec<String>,
    #[serde(default)]
    pub summary_format: SummaryFormat,
    #[serde(default = "default_workers")]
    pub workers: usize,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default)]
    pub summary_env: Option<String>,
    #[serde(default)]
    pub require_distinct_family: bool,
    #[serde(default)]
    pub retry_exit_codes: Vec<i32>,
    #[serde(default)]
    pub retry_patterns: Vec<String>,
    #[serde(default)]
    pub max_retries: u32,
}

fn default_workers() -> usize {
    1
}

fn default_timeout_secs() -> u64 {
    1800
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorktreeConfig {
    pub mode: String,
    pub path: String,
}

impl Default for WorktreeConfig {
    fn default() -> Self {
        Self {
            mode: "persistent".into(),
            path: String::new(),
        }
    }
}

fn default_slot_prefix() -> String {
    "wt-slot-".into()
}

/// Backend used to materialize new linked worktrees (strictly opt-in; defaults to `git`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeBackend {
    #[default]
    Git,
    Twig,
    Auto,
}

impl WorktreeBackend {
    /// Resolve effective backend, honoring the `MQ_WORKTREE_BACKEND` env override when set.
    pub fn effective(self) -> Self {
        match std::env::var("MQ_WORKTREE_BACKEND")
            .ok()
            .as_deref()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("git") => Self::Git,
            Some("twig") => Self::Twig,
            Some("auto") => Self::Auto,
            _ => self,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorktreesConfig {
    pub dir: String,
    pub default_ttl_secs: u64,
    pub protect: Vec<String>,
    pub pool_size: usize,
    pub require_locks: bool,
    pub allow_overflow: bool,
    pub slot_prefix: String,
    pub clean_ignored: bool,
    pub backend: WorktreeBackend,
}

impl Default for WorktreesConfig {
    fn default() -> Self {
        Self {
            dir: ".worktrees".into(),
            default_ttl_secs: 1800,
            protect: Vec::new(),
            pool_size: 0,
            require_locks: false,
            allow_overflow: true,
            slot_prefix: default_slot_prefix(),
            clean_ignored: false,
            backend: WorktreeBackend::Git,
        }
    }
}

fn default_pre_push_timeout_secs() -> u64 {
    120
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HooksConfig {
    pub pre_submit: String,
    /// Optional hook run after gates pass and before `atomic_push` (outside `state.lock`,
    /// fail-open with `pre_push_timeout_secs`). Exports `MQ_CANDIDATE_SHA`, `MQ_BASE_SHA`,
    /// `MQ_WORKTREE_PATH`, and `MQ_TARGET_BRANCH`. Useful for staging `SKR1` baselines before
    /// `target_branch` advances.
    pub pre_push: String,
    #[serde(default = "default_pre_push_timeout_secs")]
    pub pre_push_timeout_secs: u64,
    pub post_land: String,
    /// Non-blocking `post_land` hook spawned detached (stdin/stdout/stderr null) so it never blocks the drainer.
    pub post_land_async: String,
    pub on_fail: String,
    pub on_prune: String,
    pub on_abandon: String,
}

impl Default for HooksConfig {
    fn default() -> Self {
        Self {
            pre_submit: String::new(),
            pre_push: String::new(),
            pre_push_timeout_secs: default_pre_push_timeout_secs(),
            post_land: String::new(),
            post_land_async: String::new(),
            on_fail: String::new(),
            on_prune: String::new(),
            on_abandon: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FixerConfig {
    pub command: String,
    pub max_concurrent: usize,
    pub max_attempts: u32,
    pub ttl_secs: u64,
}

impl Default for FixerConfig {
    fn default() -> Self {
        Self {
            command: String::new(),
            max_concurrent: 2,
            max_attempts: 2,
            ttl_secs: 1800,
        }
    }
}

/// Source from which the active configuration was loaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigSource {
    TrustedTargetCommit(String),
    OperatorFile(String),
    RepoWorkingTree,
    Defaults,
}

/// Load `.mq.toml` from the TRUSTED target branch commit (`base_sha`), NEVER from a candidate.
/// Falls back to an operator-specified override path or defaults if the target commit has no `.mq.toml`.
pub fn load_trusted_config(
    repo: &GitRepo,
    base_sha: Option<&str>,
    operator_override: Option<&Path>,
    verify_cmd_override: Option<&str>,
) -> Result<(MqConfig, ConfigSource)> {
    let (mut cfg, src) = if let Some(path) = operator_override {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read operator config {}", path.display()))?;
        let parsed = MqConfig::parse_toml(&raw)
            .with_context(|| format!("invalid .mq.toml in {}", path.display()))?;
        (parsed, ConfigSource::OperatorFile(path.display().to_string()))
    } else if let Some(sha) = base_sha {
        if let Some(raw) = repo.show_file(sha, ".mq.toml")? {
            let parsed = MqConfig::parse_toml(&raw)
                .with_context(|| format!("invalid .mq.toml in trusted target commit {sha}"))?;
            (parsed, ConfigSource::TrustedTargetCommit(sha.to_string()))
        } else {
            // Target branch commit has no .mq.toml; fall back to defaults (never untrusted candidate).
            (MqConfig::default(), ConfigSource::Defaults)
        }
    } else {
        let local_path = repo.root().join(".mq.toml");
        if local_path.exists() {
            let raw = std::fs::read_to_string(&local_path)
                .with_context(|| format!("failed to read {}", local_path.display()))?;
            let parsed = MqConfig::parse_toml(&raw)
                .with_context(|| format!("invalid .mq.toml in {}", local_path.display()))?;
            (parsed, ConfigSource::RepoWorkingTree)
        } else {
            (MqConfig::default(), ConfigSource::Defaults)
        }
    };

    if let Some(cmd) = verify_cmd_override {
        cfg.gates = vec![GateConfig {
            name: "verify".into(),
            run: cmd.to_string(),
            needs: Vec::new(),
            paths: Vec::new(),
            scope: GateScope::Full,
            include_tags: Vec::new(),
            exclude_tags: Vec::new(),
            summary_format: SummaryFormat::Json,
            workers: 1,
            timeout_secs: default_timeout_secs(),
            summary_env: None,
            require_distinct_family: false,
            retry_exit_codes: Vec::new(),
            retry_patterns: Vec::new(),
            max_retries: 0,
        }];
    }

    Ok((cfg, src))
}

/// Resolve and load `.mq.toml` from the trusted target branch ref first:
/// 1. `refs/remotes/<remote>/<target>` (when a remote is active and the commit contains `.mq.toml`),
/// 2. `refs/heads/<target>` (when local target exists and contains `.mq.toml`),
/// 3. working tree `.mq.toml` / defaults (only when neither ref exists or has `.mq.toml`).
pub fn load_trusted_target_config(
    repo: &GitRepo,
    local_only: bool,
) -> Result<(MqConfig, ConfigSource, Option<String>, String)> {
    let boot_res = load_trusted_config(repo, None, None, None);
    let (boot_cfg, boot_src) = match &boot_res {
        Ok((c, s)) => (c.clone(), s.clone()),
        Err(_) => (MqConfig::default(), ConfigSource::Defaults),
    };

    let boot_remote = if !local_only && repo.has_remote(&boot_cfg.queue.remote) {
        Some(boot_cfg.queue.remote.clone())
    } else {
        None
    };
    let initial_target =
        repo.detect_target_branch(boot_remote.as_deref(), &boot_cfg.queue.target_branch)?;

    let mut candidate_refs: Vec<String> = Vec::new();
    if let Some(ref rem) = boot_remote {
        candidate_refs.push(format!("refs/remotes/{rem}/{initial_target}"));
    }
    candidate_refs.push(format!("refs/heads/{initial_target}"));

    let mut resolved: Option<(MqConfig, ConfigSource)> = None;
    for ref_name in &candidate_refs {
        if let Some(sha) = repo.rev_parse_opt(ref_name) {
            if repo.show_file(&sha, ".mq.toml")?.is_some() {
                resolved = Some(load_trusted_config(repo, Some(&sha), None, None)?);
                break;
            }
        }
    }

    let (cfg, src) = match resolved {
        Some(pair) => pair,
        None => {
            boot_res?;
            (boot_cfg, boot_src)
        }
    };

    let remote = if !local_only && repo.has_remote(&cfg.queue.remote) {
        Some(cfg.queue.remote.clone())
    } else {
        None
    };
    let target_branch = repo.detect_target_branch(remote.as_deref(), &cfg.queue.target_branch)?;
    Ok((cfg, src, remote, target_branch))
}

/// Render a clean starter `.mq.toml` for `git mq init`.
pub fn render_default_config(verify_cmd: Option<&str>) -> String {
    let cmd = verify_cmd.unwrap_or("cargo test");
    format!(
        r#"[queue]
remote = "origin"
target_branch = "auto"
queue_sync = "local"            # "local" (default, fast) or "remote" (sync refs/mq/* for multi-machine)
ref_prefix = "refs/mq/queue/"
failed_prefix = "refs/mq/failed/"
batch_size = 4
adaptive_batch = true
strategy = "cherry-pick"
bisect = "binary"
push_policy = "auto"
direct_push = "block"           # "block" (default), "block_during_drain", or "allow"
auto_drain = true               # true: start a background drain automatically on submit
poll_secs = 10
owner_ttl_secs = 1800           # a submitter owns its quarantined item this long (extendable, never revived)

[[gates]]
name = "verify"
run = "{cmd}"
timeout_secs = 1800
retry_exit_codes = [75]
max_retries = 2

[worktree]
mode = "persistent"
path = ""

[hooks]
pre_submit = ""
post_land = ""
on_fail = ""
"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_plane_defaults_and_strict_config() {
        let gate = "[[gates]]\nname = 'review'\nrun = 'review'\n";
        let defaults = MqConfig::parse_toml(gate).unwrap();
        assert!(defaults.worktrees.allow_overflow);
        assert!(!defaults.worktrees.require_locks);
        assert!(!defaults.gates[0].require_distinct_family);

        let strict = MqConfig::parse_toml(&format!(
            "[worktrees]\nrequire_locks = true\nallow_overflow = false\n{gate}require_distinct_family = true"
        )).unwrap();
        assert!(!strict.worktrees.allow_overflow);
        assert!(strict.worktrees.require_locks);
        assert!(strict.gates[0].require_distinct_family);
        assert_ne!(strict.verify_policy_digest(), defaults.verify_policy_digest());
        for invalid in [
            "[worktrees]\nrequire_lock = true".into(),
            "[worktrees]\nallow_overflow = 1".into(),
            format!("{gate}require_distinct_families = true"),
            format!("{gate}require_distinct_family = 'true'"),
            format!("{gate}require_distinct_family = true\nsummary_format = 'bazel_bep'"),
        ] {
            assert!(MqConfig::parse_toml(&invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn parses_full_dag_config() {
        let raw = r#"
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4
push_policy = "approve"

[[gates]]
name = "fast"
run = "echo fast"

[[gates]]
name = "slow"
run = "echo slow"
needs = ["fast"]
paths = ["src/**"]
workers = 2
retry_exit_codes = [34, 75]
max_retries = 3
"#;
        let cfg = MqConfig::parse_toml(raw).expect("valid toml");
        assert_eq!(cfg.queue.batch_size, 4);
        assert_eq!(cfg.queue.push_policy, "approve");
        assert_eq!(cfg.queue.direct_push, DirectPushPolicy::Block);
        assert_eq!(cfg.gates.len(), 2);
        assert_eq!(cfg.gates[1].needs, vec!["fast"]);
        assert_eq!(cfg.gates[1].paths, vec!["src/**"]);
        assert_eq!(cfg.gates[1].retry_exit_codes, vec![34, 75]);
        assert_eq!(cfg.gates[1].max_retries, 3);
    }

    #[test]
    fn parses_direct_push_policies_with_backward_compat_default() {
        let minimal = MqConfig::parse_toml("[queue]\n").expect("valid");
        assert_eq!(minimal.queue.direct_push, DirectPushPolicy::Block);

        let block = MqConfig::parse_toml("[queue]\ndirect_push = \"block\"\n").expect("valid");
        assert_eq!(block.queue.direct_push, DirectPushPolicy::Block);

        let during =
            MqConfig::parse_toml("[queue]\ndirect_push = \"block_during_drain\"\n").expect("valid");
        assert_eq!(during.queue.direct_push, DirectPushPolicy::BlockDuringDrain);

        let allow = MqConfig::parse_toml("[queue]\ndirect_push = \"allow\"\n").expect("valid");
        assert_eq!(allow.queue.direct_push, DirectPushPolicy::Allow);
        assert!(!allow.queue.auto_drain);

        let auto_d = MqConfig::parse_toml("[queue]\nauto_drain = true\n").expect("valid");
        assert!(auto_d.queue.auto_drain);
        assert_eq!(auto_d.queue.coalesce_secs, 0);
        assert_eq!(auto_d.queue.max_logs, 200);

        let tuned =
            MqConfig::parse_toml("[queue]\ncoalesce_secs = 12\nmax_logs = 50\n").expect("valid");
        assert_eq!(tuned.queue.coalesce_secs, 12);
        assert_eq!(tuned.queue.max_logs, 50);
    }

    #[test]
    fn parses_optional_worktrees_and_hooks_with_pre_push() {
        let minimal = MqConfig::parse_toml("[queue]\n").expect("valid");
        assert_eq!(minimal.worktrees.dir, ".worktrees");
        assert_eq!(minimal.worktrees.default_ttl_secs, 1800);
        assert!(minimal.worktrees.protect.is_empty());
        assert!(minimal.hooks.pre_push.is_empty());
        assert_eq!(minimal.hooks.pre_push_timeout_secs, 120);
        assert!(minimal.hooks.on_prune.is_empty());
        assert!(minimal.hooks.on_abandon.is_empty());

        let custom = MqConfig::parse_toml(
            r#"
[worktrees]
dir = ".agent-wt"
default_ttl_secs = 900
protect = ["keep-me", ".agent-wt/pinned"]

[hooks]
pre_push = "bash rbe/stage_skr1.sh"
pre_push_timeout_secs = 45
on_prune = "echo pruned"
on_abandon = "echo abandoned"
"#,
        )
        .expect("valid custom toml");
        assert_eq!(custom.worktrees.dir, ".agent-wt");
        assert_eq!(custom.worktrees.default_ttl_secs, 900);
        assert_eq!(custom.worktrees.protect, vec!["keep-me", ".agent-wt/pinned"]);
        assert_eq!(custom.hooks.pre_push, "bash rbe/stage_skr1.sh");
        assert_eq!(custom.hooks.pre_push_timeout_secs, 45);
        assert_eq!(custom.hooks.on_prune, "echo pruned");
        assert_eq!(custom.hooks.on_abandon, "echo abandoned");
    }

    #[test]
    fn parses_impact_schedule_defaults_and_overrides() {
        let with_defaults = MqConfig::parse_toml(
            r#"
[impact]
driver = "bazel"
"#,
        )
        .expect("valid default impact toml");
        let imp = with_defaults.impact.expect("impact configured");
        assert_eq!(imp.driver, Some(ImpactDriver::Bazel));
        assert_eq!(imp.schedule, ImpactScheduleMode::Auto);
        assert_eq!(imp.fast_lane_max_targets, 16);
        assert_eq!(imp.max_defer_secs, 300);

        let with_overrides = MqConfig::parse_toml(
            r#"
[impact]
driver = "bazel-delta"
schedule = "fifo"
fast_lane_max_targets = 8
max_defer_secs = 60
"#,
        )
        .expect("valid override impact toml");
        let imp = with_overrides.impact.expect("impact configured");
        assert_eq!(imp.driver, Some(ImpactDriver::BazelDelta));
        assert_eq!(imp.schedule, ImpactScheduleMode::Fifo);
        assert_eq!(imp.fast_lane_max_targets, 8);
        assert_eq!(imp.max_defer_secs, 60);
    }

    #[test]
    fn rejects_unknown_toml_fields_unknown_drivers_and_conflicting_impact_keys() {
        // 1. Unknown top-level section (e.g. legacy `[verify]`).
        let err_top = MqConfig::parse_toml("[verify]\ncommand = \"true\"\n").unwrap_err();
        assert!(
            format!("{err_top:#}").contains("unknown field `verify`"),
            "got: {err_top:#}"
        );

        // 2. Unknown field inside `[queue]`, `[impact]`, `[[gates]]`, or `[hooks]`.
        for bad in [
            "[queue]\nbatch_sz = 4\n",
            "[impact]\ndriver = \"bazel\"\nextra_typo = true\n",
            "[[gates]]\nname = \"v\"\nrun = \"true\"\ntimout_secs = 10\n",
            "[hooks]\npost_push = \"echo hi\"\n",
        ] {
            let e = MqConfig::parse_toml(bad).unwrap_err();
            assert!(
                format!("{e:#}").contains("unknown field"),
                "expected unknown field error for `{bad}`, got: {e:#}"
            );
        }

        // 3. Unknown `[impact] driver = "typo"` rejected at TOML parse time!
        let err_drv = MqConfig::parse_toml("[impact]\ndriver = \"typo\"\n").unwrap_err();
        assert!(
            format!("{err_drv:#}").contains("unknown variant `typo`"),
            "got: {err_drv:#}"
        );

        // 4. Conflicting `driver` + `cmd` rejected loudly!
        let err_both = MqConfig::parse_toml(
            "[impact]\ndriver = \"bazel-delta\"\ncmd = \"sh ./custom.sh\"\n",
        )
        .unwrap_err();
        assert!(
            format!("{err_both:#}").contains("mutually exclusive"),
            "got: {err_both:#}"
        );

        // 5. Empty `[impact]` with neither `driver` nor `cmd` rejected loudly!
        let err_empty = MqConfig::parse_toml("[impact]\nschedule = \"auto\"\n").unwrap_err();
        assert!(
            format!("{err_empty:#}").contains("must specify either `driver"),
            "got: {err_empty:#}"
        );
    }

    #[test]
    fn parses_executor_config_defaults_and_cmd_override() {
        let minimal = MqConfig::parse_toml("[queue]\n").expect("valid minimal");
        assert_eq!(minimal.executor.kind, ExecutorKind::Local);
        assert!(minimal.executor.cmd.is_none());

        let cmd_cfg = MqConfig::parse_toml(
            r#"
[executor]
kind = "cmd"
cmd = "mq-fc-executor --config firecracker.toml"
"#,
        )
        .expect("valid cmd executor toml");
        assert_eq!(cmd_cfg.executor.kind, ExecutorKind::Cmd);
        assert_eq!(
            cmd_cfg.executor.cmd.as_deref(),
            Some("mq-fc-executor --config firecracker.toml")
        );
    }
}
