pub mod commands;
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
    /// Rebase the current clean worktree onto the latest target branch tip.
    Sync {
        #[arg(long)]
        local_only: bool,
    },
    /// Show latency, failure-rate, conflict-rate, and throughput metrics.
    Stats,
    /// Print <=2 KB failure cards for quarantined items (hides actively claimed unless --all).
    Failures {
        #[arg(long)]
        latest: bool,
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        all: bool,
    },
    /// Atomically claim a quarantined failure via Git CAS lease (prevents duplicate fixer work).
    Claim {
        /// Specific failure ID to claim (omit or pass --next for oldest unclaimed failure).
        id: Option<String>,
        #[arg(long)]
        next: bool,
        #[arg(long, default_value = "agent")]
        owner: String,
        #[arg(long, default_value_t = 1800)]
        ttl: u64,
        #[arg(long)]
        local_only: bool,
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
    /// Block passively until an item lands (exit 0) or is quarantined (exit 1).
    Watch {
        id: String,
        #[arg(long, default_value_t = 250)]
        poll_ms: u64,
        #[arg(long)]
        timeout_secs: Option<u64>,
    },
    /// Pause queue draining without stopping submissions.
    Pause,
    /// Resume queue draining.
    Resume,
    /// Check repository, config, git, and worktree health.
    Doctor,
    /// Manage the single-writer pre-push guard hook.
    Hook {
        #[command(subcommand)]
        action: HookAction,
    },
    /// Start a stdio JSON-RPC 2.0 MCP server for tool-calling agents.
    Mcp,
    /// Open the live interactive terminal dashboard.
    #[cfg(feature = "tui")]
    Ui,
}

#[derive(Debug, Args)]
pub struct SubmitArgs {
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
    #[arg(long)]
    pub local_only: bool,
    #[arg(long)]
    pub allow_dirty: bool,
}

#[derive(Debug, Args)]
pub struct DrainArgs {
    #[arg(long)]
    pub once: bool,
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
    /// Remove the managed pre-push guard hook from <git-common-dir>/hooks/pre-push.
    Uninstall,
    /// Evaluate a Git pre-push hook invocation (reads ref updates from stdin).
    PrePush {
        /// Remote name passed by Git ($1).
        remote: String,
        /// Remote URL passed by Git ($2).
        url: Option<String>,
    },
}

pub fn use_json(explicit_json: bool) -> bool {
    explicit_json || !std::io::stdout().is_terminal()
}

pub fn run(cli: Cli) -> Result<i32> {
    let json = use_json(cli.json);
    commands::dispatch(cli.command, json)
}
