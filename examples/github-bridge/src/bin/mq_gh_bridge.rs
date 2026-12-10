use anyhow::Result;
use clap::{Parser, Subcommand};
use git_mq_github::bridge::Bridge;
use git_mq_github::config::BridgeConfig;
use git_mq_github::github::GhCliClient;
use git_mq_github::webhook::{bind_webhook_listener, serve_webhooks};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

#[derive(Debug, Parser)]
#[command(name = "mq-gh-bridge", about = "Minimal GitHub PR bridge for git-mq (poll + webhook)")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Run a single reconciliation pass and print JSON report.
    Once {
        #[arg(long)]
        config: PathBuf,
    },
    /// Poll GitHub on `poll_secs` (works behind NAT with zero inbound webhooks).
    Poll {
        #[arg(long)]
        config: PathBuf,
    },
    /// Serve HTTP webhooks with HMAC-SHA256 verification plus fallback polling.
    Webhook {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        listen: Option<String>,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Once { config } => {
            let cfg = BridgeConfig::from_file(&config)?;
            let bridge = Bridge::new(cfg.clone(), GhCliClient::new(cfg));
            let rep = bridge.reconcile_once()?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
            Ok(())
        }
        Cmd::Poll { config } => {
            let cfg = BridgeConfig::from_file(&config)?;
            let bridge = Bridge::new(cfg.clone(), GhCliClient::new(cfg));
            let stop = AtomicBool::new(false);
            bridge.run_poll_loop(&stop)
        }
        Cmd::Webhook { config, listen } => {
            let mut cfg = BridgeConfig::from_file(&config)?;
            if let Some(addr) = listen {
                cfg.webhook_listen = addr;
            }
            let secret = cfg.webhook_secret().map(|s| s.into_bytes());
            let (listener, addr) = bind_webhook_listener(&cfg.webhook_listen)?;
            eprintln!("mq-gh-bridge listening on http://{addr}{}", cfg.webhook_path);
            let bridge = Arc::new(Bridge::new(cfg.clone(), GhCliClient::new(cfg)));
            let stop = Arc::new(AtomicBool::new(false));
            serve_webhooks(listener, bridge, secret, stop)
        }
    }
}
