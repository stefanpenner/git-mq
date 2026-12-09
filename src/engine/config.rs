use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;

use crate::core::bisect::BisectMode;
use crate::engine::git::GitRepo;

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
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

/// Gate execution backend (`[executor]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutorKind {
    #[default]
    Local,
    FirecrackerVsock,
}

/// Action Cache write policy enforced by `mq-vsock-proxy` on guest RBE traffic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcWritePolicy {
    /// Block `ActionCache.UpdateActionResult` from speculative guest VMs.
    #[default]
    Block,
    /// Tag writes with an isolated speculative instance name.
    RewriteInstance,
    /// Allow writes upstream (recommended only for `TrustedMain`).
    Allow,
}

/// Gate executor backend configuration (`[executor]`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ExecutorConfig {
    pub kind: ExecutorKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub firecracker: Option<FirecrackerConfig>,
}

/// Firecracker microVM + UDS-bridged `AF_VSOCK` execution settings (`[executor.firecracker]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FirecrackerConfig {
    pub firecracker_bin: String,
    pub jailer_bin: Option<String>,
    pub snapshot_path: String,
    pub mem_file_path: String,
    /// Exact vsock UDS path recorded inside `snapshot_path` when restoring without `jailer`.
    pub snapshot_vsock_uds_path: Option<String>,
    /// Exact rootfs block path recorded inside `snapshot_path` (destination for `cow_clone_cmd`).
    pub snapshot_rootfs_path: Option<String>,
    pub rootfs_base_path: Option<String>,
    pub cow_clone_cmd: Option<String>,
    pub runtime_dir: String,
    /// Existing Firecracker vsock UDS endpoint (when connecting to a pre-warmed VM/pool).
    pub vsock_uds_path: Option<String>,
    pub control_port: u32,
    pub rbe_proxy_port: u32,
    pub rbe_upstream_addr: Option<String>,
    pub speculative_ac_policy: AcWritePolicy,
    pub speculative_instance_name: String,
    pub reseed_entropy: bool,
    pub guest_workspace: String,
    pub connect_timeout_secs: u64,
}

impl Default for FirecrackerConfig {
    fn default() -> Self {
        Self {
            firecracker_bin: "firecracker".into(),
            jailer_bin: None,
            snapshot_path: String::new(),
            mem_file_path: String::new(),
            snapshot_vsock_uds_path: None,
            snapshot_rootfs_path: None,
            rootfs_base_path: None,
            cow_clone_cmd: None,
            runtime_dir: "/tmp/git-mq-fc".into(),
            vsock_uds_path: None,
            control_port: 5200,
            rbe_proxy_port: 5201,
            rbe_upstream_addr: None,
            speculative_ac_policy: AcWritePolicy::Block,
            speculative_instance_name: "mq-speculative".into(),
            reseed_entropy: true,
            guest_workspace: "/workspace".into(),
            connect_timeout_secs: 15,
        }
    }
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

/// Optional dependency-graph analyzer configuration (`[impact]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ImpactConfig {
    /// Built-in graph driver (e.g. `"bazel"`).
    pub driver: Option<String>,
    /// External analyzer command reading stdin JSON v1 and writing stdout JSON v1.
    pub cmd: Option<String>,
    /// Bazel query universe patterns (defaults to `["//..."]`).
    pub universe: Vec<String>,
    /// Override path/name for the `bazel` binary (defaults to `"bazel"`).
    pub bazel_bin: Option<String>,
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
}

impl Default for ImpactConfig {
    fn default() -> Self {
        Self {
            driver: None,
            cmd: None,
            universe: Vec::new(),
            bazel_bin: None,
            barrier_paths: Vec::new(),
            always_verify: Vec::new(),
            exclude_affected: Vec::new(),
            timeout_secs: 60,
            on_error: "barrier".into(),
            schedule: ImpactScheduleMode::Auto,
            fast_lane_max_targets: 16,
            max_defer_secs: 300,
        }
    }
}

impl ImpactConfig {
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
#[serde(default)]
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
pub struct GateConfig {
    pub name: String,
    pub run: String,
    #[serde(default)]
    pub needs: Vec<String>,
    #[serde(default)]
    pub paths: Vec<String>,
    #[serde(default)]
    pub scope: GateScope,
    #[serde(default)]
    pub summary_format: SummaryFormat,
    #[serde(default = "default_workers")]
    pub workers: usize,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default)]
    pub summary_env: Option<String>,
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
#[serde(default)]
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorktreesConfig {
    pub dir: String,
    pub default_ttl_secs: u64,
    pub protect: Vec<String>,
    pub pool_size: usize,
    pub slot_prefix: String,
    pub clean_ignored: bool,
}

impl Default for WorktreesConfig {
    fn default() -> Self {
        Self {
            dir: ".worktrees".into(),
            default_ttl_secs: 1800,
            protect: Vec::new(),
            pool_size: 0,
            slot_prefix: default_slot_prefix(),
            clean_ignored: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct HooksConfig {
    pub pre_submit: String,
    pub post_land: String,
    pub on_fail: String,
    pub on_prune: String,
    pub on_abandon: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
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
        let parsed: MqConfig = toml::from_str(&raw)
            .with_context(|| format!("invalid TOML in {}", path.display()))?;
        (parsed, ConfigSource::OperatorFile(path.display().to_string()))
    } else if let Some(sha) = base_sha {
        if let Some(raw) = repo.show_file(sha, ".mq.toml")? {
            let parsed: MqConfig = toml::from_str(&raw)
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
            let parsed: MqConfig = toml::from_str(&raw)
                .with_context(|| format!("invalid TOML in {}", local_path.display()))?;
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
            summary_format: SummaryFormat::Json,
            workers: 1,
            timeout_secs: default_timeout_secs(),
            summary_env: None,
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
///
/// Mirrors `drain.rs` and `hook.rs` trust semantics so stale local checkouts or candidate branches
/// never shadow `.mq.toml` settings (such as `[worktrees] protect`) that already landed on target.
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
        let cfg: MqConfig = toml::from_str(raw).expect("valid toml");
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
        let minimal: MqConfig = toml::from_str("[queue]\n").expect("valid");
        assert_eq!(minimal.queue.direct_push, DirectPushPolicy::Block);

        let block: MqConfig =
            toml::from_str("[queue]\ndirect_push = \"block\"\n").expect("valid");
        assert_eq!(block.queue.direct_push, DirectPushPolicy::Block);

        let during: MqConfig =
            toml::from_str("[queue]\ndirect_push = \"block_during_drain\"\n").expect("valid");
        assert_eq!(during.queue.direct_push, DirectPushPolicy::BlockDuringDrain);

        let allow: MqConfig =
            toml::from_str("[queue]\ndirect_push = \"allow\"\n").expect("valid");
        assert_eq!(allow.queue.direct_push, DirectPushPolicy::Allow);
        assert!(!allow.queue.auto_drain);

        let auto_d: MqConfig =
            toml::from_str("[queue]\nauto_drain = true\n").expect("valid");
        assert!(auto_d.queue.auto_drain);
        assert_eq!(auto_d.queue.coalesce_secs, 0);
        assert_eq!(auto_d.queue.max_logs, 200);

        let tuned: MqConfig =
            toml::from_str("[queue]\ncoalesce_secs = 12\nmax_logs = 50\n").expect("valid");
        assert_eq!(tuned.queue.coalesce_secs, 12);
        assert_eq!(tuned.queue.max_logs, 50);
    }

    #[test]
    fn parses_optional_worktrees_and_hooks_with_backward_compat() {
        let minimal: MqConfig = toml::from_str("[queue]\n").expect("valid");
        assert_eq!(minimal.worktrees.dir, ".worktrees");
        assert_eq!(minimal.worktrees.default_ttl_secs, 1800);
        assert!(minimal.worktrees.protect.is_empty());
        assert!(minimal.hooks.on_prune.is_empty());
        assert!(minimal.hooks.on_abandon.is_empty());

        let custom: MqConfig = toml::from_str(
            r#"
[worktrees]
dir = ".agent-wt"
default_ttl_secs = 900
protect = ["keep-me", ".agent-wt/pinned"]

[hooks]
on_prune = "echo pruned"
on_abandon = "echo abandoned"
"#,
        )
        .expect("valid custom toml");
        assert_eq!(custom.worktrees.dir, ".agent-wt");
        assert_eq!(custom.worktrees.default_ttl_secs, 900);
        assert_eq!(custom.worktrees.protect, vec!["keep-me", ".agent-wt/pinned"]);
        assert_eq!(custom.hooks.on_prune, "echo pruned");
        assert_eq!(custom.hooks.on_abandon, "echo abandoned");
    }

    #[test]
    fn parses_impact_schedule_defaults_and_overrides() {
        let with_defaults: MqConfig = toml::from_str(
            r#"
[impact]
driver = "bazel"
"#,
        )
        .expect("valid default impact toml");
        let imp = with_defaults.impact.expect("impact configured");
        assert_eq!(imp.schedule, ImpactScheduleMode::Auto);
        assert_eq!(imp.fast_lane_max_targets, 16);
        assert_eq!(imp.max_defer_secs, 300);

        let with_overrides: MqConfig = toml::from_str(
            r#"
[impact]
driver = "bazel"
schedule = "fifo"
fast_lane_max_targets = 8
max_defer_secs = 60
"#,
        )
        .expect("valid override impact toml");
        let imp = with_overrides.impact.expect("impact configured");
        assert_eq!(imp.schedule, ImpactScheduleMode::Fifo);
        assert_eq!(imp.fast_lane_max_targets, 8);
        assert_eq!(imp.max_defer_secs, 60);
    }

    #[test]
    fn parses_executor_config_defaults_and_firecracker_overrides() {
        let minimal: MqConfig = toml::from_str("[queue]\n").expect("valid minimal");
        assert_eq!(minimal.executor.kind, ExecutorKind::Local);
        assert!(minimal.executor.firecracker.is_none());

        let fc_cfg: MqConfig = toml::from_str(
            r#"
[executor]
kind = "firecracker_vsock"

[executor.firecracker]
snapshot_path = "/var/lib/mq/main.snap"
mem_file_path = "/var/lib/mq/main.mem"
snapshot_vsock_uds_path = "/tmp/git-mq-fc/v.sock"
snapshot_rootfs_path = "/var/lib/mq/root.ext4"
rbe_upstream_addr = "127.0.0.1:8980"
speculative_ac_policy = "block"
control_port = 5200
rbe_proxy_port = 5201
"#,
        )
        .expect("valid firecracker toml");
        assert_eq!(fc_cfg.executor.kind, ExecutorKind::FirecrackerVsock);
        let fc = fc_cfg.executor.firecracker.expect("firecracker config");
        assert_eq!(fc.firecracker_bin, "firecracker");
        assert_eq!(fc.snapshot_path, "/var/lib/mq/main.snap");
        assert_eq!(fc.mem_file_path, "/var/lib/mq/main.mem");
        assert_eq!(fc.snapshot_vsock_uds_path.as_deref(), Some("/tmp/git-mq-fc/v.sock"));
        assert_eq!(fc.snapshot_rootfs_path.as_deref(), Some("/var/lib/mq/root.ext4"));
        assert_eq!(fc.rbe_upstream_addr.as_deref(), Some("127.0.0.1:8980"));
        assert_eq!(fc.speculative_ac_policy, AcWritePolicy::Block);
        assert!(fc.reseed_entropy);
        assert_eq!(fc.guest_workspace, "/workspace");
    }
}
