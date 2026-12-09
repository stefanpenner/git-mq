use anyhow::{Context, Result};
use clap::Parser;
use git_mq::engine::executor::ExecutorRequestV1;
use git_mq_firecracker::{config::FirecrackerConfig, execute_executor_request_v1};
use std::io::{self, Read, Write};
use std::path::PathBuf;

/// External `[executor] kind = "cmd"` bridge running git-mq gates inside Firecracker MicroVMs.
#[derive(Parser)]
#[command(name = "mq-fc-executor")]
struct Cli {
    /// Path to Firecracker TOML config (supports top-level fields or `[firecracker]`).
    #[arg(long, env = "MQ_FC_CONFIG", default_value = "firecracker.toml")]
    config: PathBuf,
}

fn run() -> Result<()> {
    let cli = Cli::parse();
    let cfg = FirecrackerConfig::load_from_file(&cli.config)?;

    let mut stdin_buf = Vec::new();
    io::stdin()
        .read_to_end(&mut stdin_buf)
        .context("failed reading ExecutorRequestV1 from stdin")?;
    let req: ExecutorRequestV1 =
        serde_json::from_slice(&stdin_buf).context("failed parsing ExecutorRequestV1 JSON")?;

    let resp = execute_executor_request_v1(&cfg, &req)?;
    let out = serde_json::to_vec(&resp)?;
    io::stdout().write_all(&out)?;
    io::stdout().write_all(b"\n")?;
    io::stdout().flush()?;
    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("mq-fc-executor error: {e:#}");
        std::process::exit(1);
    }
}
