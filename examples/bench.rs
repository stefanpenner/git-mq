//! Benchmark git-mq orchestration overhead, gate scaling, and failure/conflict interference.

use anyhow::{bail, Context, Result};
use clap::Parser;
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

#[derive(Parser, Debug)]
#[command(about = "Benchmark git-mq orchestration overhead and batch throughput")]
struct Cli {
    #[arg(long)]
    suite: bool,
    #[arg(long, default_value_t = 20)]
    agents: usize,
    #[arg(long, default_value_t = 5)]
    commits_per_agent: usize,
    #[arg(long, default_value = "4,16,32,64")]
    batch_sizes: String,
    #[arg(long, default_value_t = 0.0)]
    gate_secs: f64,
    #[arg(long, default_value_t = 0.0)]
    fail_rate: f64,
    #[arg(long, default_value_t = 0.0)]
    conflict_rate: f64,
}

#[derive(Clone, Copy)]
struct BenchConfig {
    agents: usize,
    commits_per_agent: usize,
    batch_size: usize,
    gate_secs: f64,
    fail_rate: f64,
    conflict_rate: f64,
}

struct BenchResult {
    batch_size: usize,
    agents: usize,
    landed: usize,
    quarantined: usize,
    batches: usize,
    submit_dur: Duration,
    drain_dur: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommitKind {
    Clean,
    Fail,
    Conflict,
}

#[derive(Deserialize, Debug, Default, PartialEq, Eq)]
struct MqCounts {
    queued: usize,
    testing: usize,
    landed: usize,
    quarantined: usize,
}

#[derive(Deserialize)]
struct MqStatus {
    counts: MqCounts,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    if cli.suite {
        return run_suite();
    }

    let batch_sizes = parse_batch_sizes(&cli.batch_sizes)?;
    println!(
        "Benchmarking git-mq: {} parallel agents x {} commits (gate_secs={:.2}, fail_rate={:.3}, conflict_rate={:.3}):",
        cli.agents, cli.commits_per_agent, cli.gate_secs, cli.fail_rate, cli.conflict_rate
    );

    for batch_size in batch_sizes {
        let cfg = BenchConfig {
            agents: cli.agents,
            commits_per_agent: cli.commits_per_agent,
            batch_size,
            gate_secs: cli.gate_secs,
            fail_rate: cli.fail_rate,
            conflict_rate: cli.conflict_rate,
        };
        let res = run_bench(cfg)?;
        print_result(&res, cfg.gate_secs);
    }
    Ok(())
}

fn run_suite() -> Result<()> {
    let steps = [
        ("=== 1/4: Pure orchestration overhead (gate=0s, 20 agents x 5 commits = 100) ===", BenchConfig { agents: 20, commits_per_agent: 5, batch_size: 4, gate_secs: 0.0, fail_rate: 0.0, conflict_rate: 0.0 }),
        ("", BenchConfig { agents: 20, commits_per_agent: 5, batch_size: 16, gate_secs: 0.0, fail_rate: 0.0, conflict_rate: 0.0 }),
        ("", BenchConfig { agents: 20, commits_per_agent: 5, batch_size: 64, gate_secs: 0.0, fail_rate: 0.0, conflict_rate: 0.0 }),
        ("\n=== 2/4: Warm cache-hit gate (gate=2s, batch_size=16, 16 agents x 2 commits = 32) ===", BenchConfig { agents: 16, commits_per_agent: 2, batch_size: 16, gate_secs: 2.0, fail_rate: 0.0, conflict_rate: 0.0 }),
        ("\n=== 3/4: Incremental warm gate (gate=15s, batch_size=16, 16 agents x 2 commits = 32) ===", BenchConfig { agents: 16, commits_per_agent: 2, batch_size: 16, gate_secs: 15.0, fail_rate: 0.0, conflict_rate: 0.0 }),
        ("\n=== 4/4: 1-minute build gate (gate=60s, batch_size=16, 16 agents x 2 commits = 32) ===", BenchConfig { agents: 16, commits_per_agent: 2, batch_size: 16, gate_secs: 60.0, fail_rate: 0.0, conflict_rate: 0.0 }),
    ];

    for (title, cfg) in steps {
        if !title.is_empty() {
            println!("{title}");
        }
        let res = run_bench(cfg)?;
        print_result(&res, cfg.gate_secs);
    }
    Ok(())
}

fn run_bench(cfg: BenchConfig) -> Result<BenchResult> {
    let (_tmp, main_repo, worktrees) = setup_repo(cfg)?;
    let submit_dur = submit_all(&worktrees, cfg)?;
    drain_all(&main_repo, cfg, submit_dur)
}

fn setup_repo(cfg: BenchConfig) -> Result<(TempDir, PathBuf, Vec<PathBuf>)> {
    let tmp = TempDir::with_prefix("git-mq-bench-")?;
    let root = tmp.path();
    let origin = root.join("origin.git");
    let main_repo = root.join("repo");
    let wts_dir = root.join("wts");
    std::fs::create_dir_all(&wts_dir)?;

    run_cmd(root, "git", &["init", "--bare", "--initial-branch=main", origin.to_str().unwrap()])?;
    run_cmd(root, "git", &["clone", origin.to_str().unwrap(), main_repo.to_str().unwrap()])?;
    for (k, v) in [("user.name", "Bench"), ("user.email", "bench@example.com"), ("commit.gpgsign", "false")] {
        run_cmd(&main_repo, "git", &["config", k, v])?;
    }

    std::fs::write(main_repo.join("README.md"), "bench\n")?;
    std::fs::write(main_repo.join("shared_hot.txt"), "base\n")?;
    let mq_toml = format!(
        r#"[queue]
remote = "origin"
target_branch = "main"
ref_prefix = "refs/mq/queue/"
failed_prefix = "refs/mq/failed/"
batch_size = {}
adaptive_batch = false
strategy = "cherry-pick"
bisect = "binary"
push_policy = "auto"
poll_secs = 1

[[gates]]
name = "bench"
run = "{}"
timeout_secs = 120

[worktree]
mode = "persistent"
path = ""
"#,
        cfg.batch_size,
        gate_command(cfg.gate_secs)
    );
    std::fs::write(main_repo.join(".mq.toml"), mq_toml)?;
    run_cmd(&main_repo, "git", &["add", "."])?;
    run_cmd(&main_repo, "git", &["commit", "-m", "init"])?;
    run_cmd(&main_repo, "git", &["push", "-u", "origin", "main"])?;

    let mut worktrees = Vec::with_capacity(cfg.agents);
    for i in 0..cfg.agents {
        let branch = format!("agent-{i:02}");
        let wt = wts_dir.join(&branch);
        run_cmd(&main_repo, "git", &["worktree", "add", "-b", &branch, wt.to_str().unwrap(), "main"])?;
        worktrees.push(wt);
    }

    Ok((tmp, main_repo, worktrees))
}

fn submit_all(worktrees: &[PathBuf], cfg: BenchConfig) -> Result<Duration> {
    let fail_every = rate_to_period(cfg.fail_rate);
    let conflict_every = rate_to_period(cfg.conflict_rate);
    let start = Instant::now();

    thread::scope(|s| -> Result<()> {
        let handles: Vec<_> = worktrees
            .iter()
            .enumerate()
            .map(|(idx, wt)| {
                s.spawn(move || -> Result<()> {
                    for c in 0..cfg.commits_per_agent {
                        let seq = idx * cfg.commits_per_agent + c + 1;
                        let (name, body) = commit_payload(idx, c, classify_commit(seq, fail_every, conflict_every));
                        std::fs::write(wt.join(&name), body)?;
                        run_cmd(wt, "git", &["add", &name])?;
                        run_cmd(wt, "git", &["commit", "-q", "-m", &format!("agent-{idx:02} c{c}")])?;
                        run_cmd(wt, "git", &["mq", "submit", "--name", &format!("a{idx:02}-c{c}")])?;
                    }
                    Ok(())
                })
            })
            .collect();

        for h in handles {
            h.join().map_err(|_| anyhow::anyhow!("worker thread panicked"))??;
        }
        Ok(())
    })?;

    Ok(start.elapsed())
}

fn drain_all(main_repo: &Path, cfg: BenchConfig, submit_dur: Duration) -> Result<BenchResult> {
    let total_commits = cfg.agents * cfg.commits_per_agent;
    let mut batches = 0usize;
    let start = Instant::now();

    let counts = loop {
        run_cmd(main_repo, "git", &["mq", "drain", "--once", "--push"])?;
        let raw = run_cmd(main_repo, "git", &["mq", "status"])?;
        let counts = parse_status_counts(&raw)?;
        batches += 1;
        if counts.queued == 0 && counts.testing == 0 {
            break counts;
        }
        if batches > total_commits + 10 {
            bail!("drain did not converge after {batches} runs");
        }
    };
    let drain_dur = start.elapsed();

    let rev_count: usize = run_cmd(main_repo, "git", &["rev-list", "--count", "origin/main"])?
        .trim()
        .parse()
        .context("parse rev-list count")?;

    Ok(BenchResult {
        batch_size: cfg.batch_size,
        agents: cfg.agents,
        landed: rev_count.saturating_sub(1),
        quarantined: counts.quarantined,
        batches,
        submit_dur,
        drain_dur,
    })
}

fn gate_command(gate_secs: f64) -> String {
    const CHECK_BAD: &str = "set -- BAD_*; test ! -e $1";
    if gate_secs <= 0.0 {
        CHECK_BAD.to_string()
    } else {
        format!("sleep {gate_secs:.3} && {CHECK_BAD}")
    }
}

fn rate_to_period(rate: f64) -> usize {
    if rate <= 0.0 {
        0
    } else {
        (1.0 / rate).round() as usize
    }
}

fn classify_commit(seq: usize, fail_every: usize, conflict_every: usize) -> CommitKind {
    if conflict_every > 0 && seq.is_multiple_of(conflict_every) {
        CommitKind::Conflict
    } else if fail_every > 0 && seq.is_multiple_of(fail_every) {
        CommitKind::Fail
    } else {
        CommitKind::Clean
    }
}

fn commit_payload(agent_idx: usize, commit_idx: usize, kind: CommitKind) -> (String, String) {
    match kind {
        CommitKind::Conflict => (
            "shared_hot.txt".to_string(),
            format!("conflict from agent {agent_idx} c{commit_idx}\n"),
        ),
        CommitKind::Fail => (
            format!("BAD_{agent_idx:02}_{commit_idx:02}.txt"),
            format!("bad {agent_idx} {commit_idx}\n"),
        ),
        CommitKind::Clean => (
            format!("agent_{agent_idx:02}_{commit_idx:02}.txt"),
            format!("agent {agent_idx} commit {commit_idx}\n"),
        ),
    }
}

fn parse_status_counts(raw: &str) -> Result<MqCounts> {
    let status: MqStatus = serde_json::from_str(raw).context("parse git mq status json")?;
    Ok(status.counts)
}

fn parse_batch_sizes(raw: &str) -> Result<Vec<usize>> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        let val: usize = p.parse().with_context(|| format!("invalid batch size {p:?}"))?;
        if val == 0 {
            bail!("batch size must be > 0");
        }
        out.push(val);
    }
    if out.is_empty() {
        bail!("no valid batch sizes provided");
    }
    Ok(out)
}

fn rate_per_hour(count: usize, d: Duration) -> f64 {
    let secs = d.as_secs_f64();
    if count == 0 || secs <= 0.0 {
        0.0
    } else {
        (count as f64) / (secs / 3600.0)
    }
}

fn print_result(r: &BenchResult, gate_secs: f64) {
    let e2e_dur = r.submit_dur + r.drain_dur;
    let drain_hr = rate_per_hour(r.landed, r.drain_dur);
    let e2e_hr = rate_per_hour(r.landed, e2e_dur);
    let extra = if r.landed > 0 && gate_secs <= 0.0 {
        format!(" | overhead={:.1}ms/commit", (r.drain_dur.as_secs_f64() * 1000.0) / (r.landed as f64))
    } else {
        String::new()
    };

    println!(
        "batch_size={:<2} | agents={} landed={:<3} quarantined={:<2} | submit={:5.2}s | drain={:6.2}s ({} runs) | drain_rate={:6.0}/hr | e2e_rate={:6.0}/hr{}",
        r.batch_size,
        r.agents,
        r.landed,
        r.quarantined,
        r.submit_dur.as_secs_f64(),
        r.drain_dur.as_secs_f64(),
        r.batches,
        drain_hr,
        e2e_hr,
        extra
    );
}

fn run_cmd(dir: &Path, bin: &str, args: &[&str]) -> Result<String> {
    let out = Command::new(bin)
        .args(args)
        .current_dir(dir)
        .output()
        .with_context(|| format!("spawn {bin}"))?;
    if !out.status.success() {
        bail!(
            "{bin} {} failed ({:?}):\nstdout: {}\nstderr: {}",
            args.join(" "),
            out.status.code(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gate_command_boundaries() {
        assert_eq!(gate_command(0.0), "set -- BAD_*; test ! -e $1");
        assert_eq!(gate_command(-1.0), "set -- BAD_*; test ! -e $1");
        assert_eq!(gate_command(1.5), "sleep 1.500 && set -- BAD_*; test ! -e $1");
    }

    #[test]
    fn classify_commit_and_payload_precedence() {
        assert_eq!(classify_commit(1, 0, 0), CommitKind::Clean);
        assert_eq!(classify_commit(20, 20, 0), CommitKind::Fail);
        assert_eq!(classify_commit(20, 20, 20), CommitKind::Conflict);

        assert_eq!(commit_payload(3, 1, CommitKind::Conflict).0, "shared_hot.txt");
        assert_eq!(commit_payload(3, 1, CommitKind::Fail).0, "BAD_03_01.txt");
        assert_eq!(commit_payload(3, 1, CommitKind::Clean).0, "agent_03_01.txt");
    }

    #[test]
    fn parse_batch_sizes_valid_and_invalid() {
        assert_eq!(parse_batch_sizes("4, 16, , 64").unwrap(), vec![4, 16, 64]);
        for bad in ["", "0", "-4", "abc"] {
            assert!(parse_batch_sizes(bad).is_err(), "expected err for {bad:?}");
        }
    }

    #[test]
    fn parse_status_counts_valid_and_invalid() {
        let c = parse_status_counts(r#"{"counts":{"queued":0,"testing":0,"landed":12,"quarantined":2}}"#).unwrap();
        assert_eq!(c, MqCounts { queued: 0, testing: 0, landed: 12, quarantined: 2 });
        assert!(parse_status_counts("not json").is_err());
    }

    #[test]
    fn rate_per_hour_boundaries() {
        assert_eq!(rate_per_hour(0, Duration::from_secs(1)), 0.0);
        assert_eq!(rate_per_hour(10, Duration::ZERO), 0.0);
        assert!((rate_per_hour(60, Duration::from_secs(60)) - 3600.0).abs() < 1e-6);
    }

    #[test]
    fn run_bench_end_to_end() {
        if Command::new("git-mq").arg("--version").output().is_err() {
            return;
        }
        let res = run_bench(BenchConfig {
            agents: 2,
            commits_per_agent: 2,
            batch_size: 2,
            gate_secs: 0.0,
            fail_rate: 0.25,
            conflict_rate: 0.0,
        })
        .unwrap();
        assert_eq!(res.landed, 3);
        assert_eq!(res.quarantined, 1);
    }
}
