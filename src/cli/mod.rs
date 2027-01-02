pub mod commands;
pub mod doctor_fmt;
pub mod mcp;

use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use std::io::IsTerminal;
use std::path::PathBuf;

/// Shift merge queues left: zero-token, git-native, formally verified merge queue.
#[derive(Debug, Parser)]
#[command(name = "git-mq", version, about)]
pub struct Cli {
    /// Emit compact JSON output (automatic when stdout is not a TTY).
    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Create a starter .mq.toml configuration file.
    Init {
        #[arg(long)]
        verify_cmd: Option<String>,
        #[arg(long)]
        force: bool,
    },
    /// Pin a commit (default HEAD) and enqueue it for landing.
    Submit(SubmitArgs),
    /// Verify queued batches, bisect failures, and push passing commits atomically.
    Drain(DrainArgs),
    /// Show queue state, active batch, and explicit next_action guidance.
    Status,
    /// Control admission of new feature worktrees.
    Brake {
        #[command(subcommand)]
        action: BrakeAction,
    },
    /// Rebase the current clean worktree onto the latest target branch tip.
    Sync {
        #[arg(long)]
        local_only: bool,
    },
    /// Show SRE Golden Signals (latency, traffic, errors, saturation) and worktree telemetry.
    Stats {
        /// Aggregate metrics across all local repositories from ~/.local/state/git-mq/metrics.jsonl.
        #[arg(long)]
        global: bool,
    },
    /// Print <=2 KB failure cards for quarantined items (hides actively claimed unless --all).
    Failures {
        #[arg(long)]
        latest: bool,
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        all: bool,
    },
    /// Atomically claim a quarantined failure or abandoned worktree via Git CAS lease.
    Claim {
        /// Specific failure or lease ID to claim (omit or pass --next for oldest unclaimed card).
        id: Option<String>,
        #[arg(long)]
        next: bool,
        #[arg(long, default_value = "agent")]
        owner: String,
        #[arg(long)]
        session: Option<String>,
        #[arg(long, default_value_t = 1800)]
        ttl: u64,
        #[arg(long)]
        local_only: bool,
    },
    /// Claim a failure card and dispatch the configured `[fixer]` agent with a 3-way exit contract.
    Fix {
        #[arg(long, conflicts_with = "item")]
        next: bool,
        /// Specific failure or lease ID to fix (defaults to oldest unclaimed card).
        #[arg(long)]
        item: Option<String>,
        #[arg(long)]
        background: bool,
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        force: bool,
        #[arg(long)]
        local_only: bool,
        #[arg(long, hide = true)]
        internal_run: bool,
        #[arg(long, hide = true)]
        worktree: Option<PathBuf>,
        #[arg(long, hide = true)]
        prompt_file: Option<PathBuf>,
        #[arg(long, hide = true)]
        command: Option<String>,
    },
    /// Re-enqueue a quarantined item.
    Retry {
        id: String,
        #[arg(long)]
        local_only: bool,
    },
    /// Cancel or discard a queued or quarantined item and remove its refs/failure card.
    #[command(alias = "discard")]
    Cancel {
        id: String,
        #[arg(long)]
        local_only: bool,
    },
    /// Block passively until an item or group/session barrier settles (exit 0) or fails (exit 1).
    Watch {
        #[arg(required_unless_present_any = ["group", "session"], conflicts_with_all = ["group", "session"])]
        id: Option<String>,
        /// Observe the union of these groups without claiming failures.
        #[arg(long, alias = "card")]
        group: Vec<String>,
        #[arg(long)]
        session: Option<String>,
        #[arg(long, default_value_t = 250)]
        poll_ms: u64,
        #[arg(long, hide = true)]
        timeout_secs: Option<u64>,
    },
    /// Pause queue draining without stopping submissions.
    Pause,
    /// Resume queue draining.
    Resume,
    /// Check repository, config, git, driver binaries, and SKR1/BDLT cache health.
    Doctor {
        /// Fail with non-zero exit if `.mq.toml` is missing/invalid, configured driver binaries
        /// (`bazel-delta` / `bazel`) are unresolvable/non-executable, or cache baselines are corrupt.
        #[arg(long)]
        strict: bool,
    },
    /// Analyze build-graph impact and pairwise independence for one or two refs.
    Impact {
        ref_a: String,
        ref_b: Option<String>,
        #[arg(long)]
        local_only: bool,
    },
    /// Look up which queue item, group, and session produced a landed commit.
    Who {
        /// Commit SHA or revision to look up (e.g. HEAD~1 or 9f2a1c04).
        rev: String,
    },
    /// Inspect, diff, or open batch OTel + Bazel traces in `otel-explorer` (`ote`).
    Trace(TraceArgs),
    /// Manage the single-writer pre-push guard hook.
    Hook {
        #[command(subcommand)]
        action: HookAction,
    },
    /// Manage optional leased agent worktrees and stacked DAG dependencies.
    #[command(alias = "wt")]
    Worktree {
        #[command(subcommand)]
        action: WtAction,
    },
    /// Start a stdio JSON-RPC 2.0 MCP server for tool-calling agents.
    Mcp,
    /// Open the live interactive terminal dashboard.
    #[cfg(feature = "tui")]
    Ui,
}

#[derive(Debug, Subcommand)]
pub enum BrakeAction {
    /// Set the repository brake and replace its reason.
    Set {
        #[arg(value_enum)]
        level: crate::engine::brake::BrakeLevel,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Show the current brake and reason.
    Status,
}

#[derive(Debug, Args)]
pub struct SubmitArgs {
    /// Model family that authored the change.
    #[arg(long, value_enum)]
    pub author_family: Option<crate::core::state::AuthorFamily>,
    /// Model identifier to provide to review gates.
    #[arg(long)]
    pub author_model: Option<String>,
    #[arg(long)]
    pub branch: Option<String>,
    #[arg(long)]
    pub name: Option<String>,
    #[arg(long, default_value = "normal")]
    pub priority: String,
    #[arg(long)]
    pub after: Vec<String>,
    #[arg(long)]
    pub replaces: Option<String>,
    #[arg(long)]
    pub owner: Option<String>,
    #[arg(long)]
    pub session: Option<String>,
    /// Optional opaque external task ID stored on the queue item, `status --json`, and `events.jsonl`.
    #[arg(long)]
    pub task_id: Option<String>,
    #[arg(long, alias = "card")]
    pub group: Option<String>,
    #[arg(long)]
    pub local_only: bool,
    #[arg(long)]
    pub allow_dirty: bool,
    /// Skip the in-memory `git merge-tree` conflict preflight check before enqueuing.
    #[arg(long)]
    pub no_preflight: bool,
    /// Spawn a detached background drain if no drainer currently holds DrainLock.
    #[arg(long)]
    pub drain: bool,
    /// Block passively after enqueuing until the item lands (exit 0) or is quarantined (exit 1).
    #[arg(long, alias = "watch")]
    pub wait: bool,
    /// Poll interval in milliseconds when `--wait` is set.
    #[arg(long, default_value_t = 250)]
    pub poll_ms: u64,
}

#[derive(Debug, Args)]
pub struct TraceArgs {
    /// Batch number to inspect (defaults to latest traced batch).
    pub batch: Option<u64>,
    /// Collect trace files across the last N traced batches (multi-batch timeline).
    #[arg(long)]
    pub last: Option<usize>,
    /// Diff against another batch number (e.g. `git mq trace 1980 --diff 1975`, or `--diff` with 0 to diff vs previous batch).
    #[arg(long)]
    pub diff: Option<u64>,
    /// Open in `otel-explorer` / `$MQ_TRACE_VIEWER` (uses `rex split` inside Rex, interactive TUI outside).
    #[arg(long)]
    pub open: bool,
    /// Print resolved trace file paths, one per line.
    #[arg(long)]
    pub files: bool,
}

#[derive(Debug, Args)]
pub struct DrainArgs {
    #[arg(long)]
    pub once: bool,
    /// Internal: loop `drain --once` until no ready queued items remain (used by auto-drain).
    #[arg(long, hide = true)]
    pub until_empty: bool,
    #[arg(long)]
    pub push: bool,
    #[arg(long)]
    pub batch_size: Option<usize>,
    #[arg(long)]
    pub verify_cmd: Option<String>,
    #[arg(long)]
    pub worktree: Option<PathBuf>,
    #[arg(long)]
    pub local_only: bool,
    #[arg(long)]
    pub config: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
pub enum HookAction {
    /// Install the managed pre-push guard hook into <git-common-dir>/hooks/pre-push.
    Install {
        /// Overwrite an existing non-git-mq pre-push hook.
        #[arg(long)]
        force: bool,
    },
    /// Remove the managed pre-push and pre-commit guard hooks from <git-common-dir>/hooks/.
    Uninstall,
    /// Evaluate a Git pre-push hook invocation (reads ref updates from stdin).
    PrePush {
        /// Remote name passed by Git ($1).
        remote: String,
        /// Remote URL passed by Git ($2).
        url: Option<String>,
    },
    /// Evaluate a Git pre-commit hook invocation (blocks agent commits on root target branch).
    PreCommit,
}

#[derive(Debug, Subcommand)]
pub enum WtAction {
    /// Create a leased linked worktree branched from target or parent lease(s).
    New {
        /// Unique lease name (e.g. feat-auth).
        name: String,
        /// Repairs remain eligible during red and incident levels.
        #[arg(long, value_enum, default_value = "feature")]
        kind: crate::engine::brake::WorkKind,
        /// Parent lease(s) to branch from (repeat for diamond merge-base; auto-adds to deps).
        #[arg(long)]
        from: Vec<String>,
        /// Additional named DAG dependencies (must land before this lease).
        #[arg(long)]
        after: Vec<String>,
        /// Opaque resource lock scope(s) to acquire exclusively on this worktree lease (repeatable).
        #[arg(long)]
        lock: Vec<String>,
        /// Explicit directory path for the linked worktree.
        #[arg(long)]
        path: Option<PathBuf>,
        /// Lease TTL in seconds (defaults to [worktrees].default_ttl_secs).
        #[arg(long)]
        ttl: Option<u64>,
        /// Owner identifier (defaults to MQ_OWNER or "agent").
        #[arg(long)]
        owner: Option<String>,
        /// Agent session URI/ID (defaults to MQ_SESSION).
        #[arg(long)]
        session: Option<String>,
        /// Optional external harness PID to watch for liveness (never auto-records git-mq's own PID).
        #[arg(long)]
        pid: Option<u32>,
        /// Orchestrator group shown in `git mq ui` (opaque to git-mq).
        #[arg(long, alias = "card")]
        group: Option<String>,
        /// One-line goal for this worktree.
        #[arg(long)]
        goal: Option<String>,
        /// Acceptance criteria.
        #[arg(long)]
        acceptance: Option<String>,
        /// Path to a JSONL/text activity log the UI tails for live progress.
        #[arg(long)]
        activity_log: Option<String>,
    },
    /// Enroll an active lease, attach its worker PID, or update descriptive metadata (empty string clears).
    Meta {
        #[arg(long)]
        pid: Option<u32>,
        /// Lease name (infers current worktree when omitted).
        name: Option<String>,
        #[arg(long, alias = "card")]
        group: Option<String>,
        /// Short UI-fitting goal shown as the worktree title in `git mq ui`.
        #[arg(long)]
        goal: Option<String>,
        /// Agent/model identity shown on the worktree card in `git mq ui`.
        #[arg(long)]
        owner: Option<String>,
        #[arg(long)]
        acceptance: Option<String>,
        #[arg(long)]
        activity_log: Option<String>,
    },
    /// Extend TTL on an active worktree lease (infers current worktree when omitted).
    Renew {
        name: Option<String>,
        #[arg(long)]
        ttl: Option<u64>,
    },
    /// Display the live worktree and queue dependency DAG.
    Dag,
    /// Adopt an existing linked worktree in-place, or --scan all linked worktrees.
    Adopt {
        path: Option<PathBuf>,
        #[arg(long)]
        scan: bool,
        #[arg(long)]
        owner: Option<String>,
        #[arg(long)]
        session: Option<String>,
    },
    /// Remove a leased worktree (use --archive to snapshot uncommitted/unlanded work first).
    Rm {
        name: String,
        #[arg(long)]
        archive: bool,
        #[arg(long)]
        force: bool,
    },
}

pub fn use_json(explicit_json: bool) -> bool {
    explicit_json || !std::io::stdout().is_terminal()
}

pub fn run(cli: Cli) -> Result<i32> {
    let json = use_json(cli.json);
    commands::dispatch(cli.command, json)
}
