#!/usr/bin/env python3
"""Benchmark git-mq orchestration overhead and modeled batch throughput.

Examples:
  # Full ~3-minute verification suite matching the README claims:
  python3 scripts/bench.py --suite

  # Pure orchestration ceiling (no-op gate):
  python3 scripts/bench.py --agents 20 --commits-per-agent 5 --batch-sizes 4 16 32 64

  # Modeled 1s warm gate with 5% failure rate (triggers binary auto-bisect):
  python3 scripts/bench.py --agents 20 --commits-per-agent 2 --batch-sizes 4 8 16 --gate-secs 1.0 --fail-rate 0.05
"""

import argparse
import concurrent.futures
import json
import subprocess
import tempfile
import time
from pathlib import Path


def run(cmd, cwd=None, check=True):
    res = subprocess.run(
        cmd,
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if check and res.returncode != 0:
        raise RuntimeError(
            f"cmd {cmd} failed ({res.returncode}):\nstdout: {res.stdout}\nstderr: {res.stderr}"
        )
    return res


def setup_repo(root: Path, batch_size: int, n_agents: int, gate_cmd: str) -> tuple[Path, Path, list[Path]]:
    origin = root / "origin.git"
    main_repo = root / "repo"
    wts_dir = root / "wts"
    wts_dir.mkdir(parents=True, exist_ok=True)

    run(["git", "init", "--bare", "--initial-branch=main", str(origin)])
    run(["git", "clone", str(origin), str(main_repo)])
    run(["git", "config", "user.name", "Bench"], cwd=main_repo)
    run(["git", "config", "user.email", "bench@example.com"], cwd=main_repo)
    run(["git", "config", "commit.gpgsign", "false"], cwd=main_repo)

    (main_repo / "README.md").write_text("bench\n")
    (main_repo / "shared_hot.txt").write_text("base\n")
    mq_toml = f"""[queue]
remote = "origin"
target_branch = "main"
ref_prefix = "refs/mq/queue/"
failed_prefix = "refs/mq/failed/"
batch_size = {batch_size}
adaptive_batch = false
strategy = "cherry-pick"
bisect = "binary"
push_policy = "auto"
poll_secs = 1

[[gates]]
name = "bench"
run = "{gate_cmd}"
timeout_secs = 60

[worktree]
mode = "persistent"
path = ""
"""
    (main_repo / ".mq.toml").write_text(mq_toml)
    run(["git", "add", "."], cwd=main_repo)
    run(["git", "commit", "-m", "init"], cwd=main_repo)
    run(["git", "push", "-u", "origin", "main"], cwd=main_repo)

    agent_wts = []
    for i in range(n_agents):
        wt = wts_dir / f"agent-{i:02d}"
        run(["git", "worktree", "add", "-b", f"agent-{i:02d}", str(wt), "main"], cwd=main_repo)
        agent_wts.append(wt)

    return origin, main_repo, agent_wts


def bench_batch_size(
    batch_size: int,
    n_agents: int,
    commits_per_agent: int,
    gate_secs: float,
    fail_rate: float,
    conflict_rate: float = 0.0,
):
    total_commits = n_agents * commits_per_agent
    check_bad = "set -- BAD_*; test ! -e $1"
    gate_cmd = check_bad if gate_secs <= 0 else f"sleep {gate_secs} && {check_bad}"
    fail_every = int(round(1.0 / fail_rate)) if fail_rate > 0 else 0
    conflict_every = int(round(1.0 / conflict_rate)) if conflict_rate > 0 else 0

    with tempfile.TemporaryDirectory(prefix="git-mq-bench-") as tmp:
        root = Path(tmp)
        _, main_repo, agent_wts = setup_repo(root, batch_size, n_agents, gate_cmd)

        def agent_work(idx: int, wt: Path):
            t0 = time.perf_counter()
            for c in range(commits_per_agent):
                seq = idx * commits_per_agent + c + 1
                is_bad = fail_every > 0 and (seq % fail_every == 0)
                is_conflict = conflict_every > 0 and (seq % conflict_every == 0)
                if is_conflict:
                    f = wt / "shared_hot.txt"
                    f.write_text(f"conflict from agent {idx} c{c}\n")
                else:
                    prefix = "BAD" if is_bad else "agent"
                    f = wt / f"{prefix}_{idx:02d}_{c:02d}.txt"
                    f.write_text(f"agent {idx} commit {c}\n")
                run(["git", "add", f.name], cwd=wt)
                run(["git", "commit", "-q", "-m", f"agent-{idx:02d} c{c}"], cwd=wt)
                run(["git", "mq", "submit", "--name", f"a{idx:02d}-c{c}"], cwd=wt)
            return time.perf_counter() - t0

        t_submit_start = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=n_agents) as pool:
            futs = [pool.submit(agent_work, i, wt) for i, wt in enumerate(agent_wts)]
            for fut in concurrent.futures.as_completed(futs):
                fut.result()
        submit_wall = time.perf_counter() - t_submit_start

        t_drain_start = time.perf_counter()
        batches = 0
        while True:
            res = run(["git", "mq", "drain", "--once", "--push"], cwd=main_repo, check=False)
            if res.returncode != 0:
                raise RuntimeError(f"drain failed: {res.stdout}\n{res.stderr}")
            st = json.loads(run(["git", "mq", "status"], cwd=main_repo).stdout)
            batches += 1
            counts = st["counts"]
            if counts["queued"] == 0 and counts["testing"] == 0:
                break
            if batches > total_commits + 10:
                raise RuntimeError(f"drain did not converge after {batches} runs: {st}")
        drain_wall = time.perf_counter() - t_drain_start

        count = int(run(["git", "rev-list", "--count", "origin/main"], cwd=main_repo).stdout.strip())
        landed = count - 1
        quarantined = counts.get("quarantined", 0)
        total_wall = submit_wall + drain_wall
        rate_per_min = landed / (total_wall / 60.0)
        drain_rate_per_min = landed / (drain_wall / 60.0)
        overhead_ms = (drain_wall / landed) * 1000.0 if landed and gate_secs <= 0 else None
        extra = f" | overhead={overhead_ms:.1f}ms/commit" if overhead_ms is not None else ""
        print(
            f"batch_size={batch_size:<2d} | agents={n_agents} landed={landed:<3d} quarantined={quarantined:<2d} | "
            f"submit={submit_wall:5.2f}s | drain={drain_wall:6.2f}s ({batches} runs) | "
            f"drain_rate={drain_rate_per_min:6.1f}/min ({drain_rate_per_min*60:,.0f}/hr) | "
            f"e2e_rate={rate_per_min:6.1f}/min ({rate_per_min*60:,.0f}/hr){extra}",
            flush=True,
        )


def run_suite():
    print("=== 1/4: Pure orchestration overhead (gate=0s, 20 agents x 5 commits = 100) ===", flush=True)
    for bs in [4, 16, 64]:
        bench_batch_size(bs, 20, 5, 0.0, 0.0)

    print("\n=== 2/4: Warm cache-hit gate (gate=2s, batch_size=16, 16 agents x 2 commits = 32) ===", flush=True)
    bench_batch_size(16, 16, 2, 2.0, 0.0)

    print("\n=== 3/4: Incremental warm gate (gate=15s, batch_size=16, 16 agents x 2 commits = 32) ===", flush=True)
    bench_batch_size(16, 16, 2, 15.0, 0.0)

    print("\n=== 4/4: 1-minute build gate (gate=60s, batch_size=16, 16 agents x 2 commits = 32) ===", flush=True)
    bench_batch_size(16, 16, 2, 60.0, 0.0)


def main():
    p = argparse.ArgumentParser(description="Benchmark git-mq orchestration overhead and batch throughput.")
    p.add_argument("--suite", action="store_true", help="Run the ~3-minute README claim verification suite")
    p.add_argument("--agents", type=int, default=20)
    p.add_argument("--commits-per-agent", type=int, default=5)
    p.add_argument("--batch-sizes", type=int, nargs="+", default=[4, 16, 32, 64])
    p.add_argument("--gate-secs", type=float, default=0.0)
    p.add_argument("--fail-rate", type=float, default=0.0)
    p.add_argument("--conflict-rate", type=float, default=0.0)
    args = p.parse_args()

    if args.suite:
        run_suite()
        return

    print(
        f"Benchmarking git-mq: {args.agents} parallel agents x {args.commits_per_agent} commits "
        f"(gate_secs={args.gate_secs}, fail_rate={args.fail_rate}, conflict_rate={args.conflict_rate}):",
        flush=True,
    )
    for bs in args.batch_sizes:
        bench_batch_size(bs, args.agents, args.commits_per_agent, args.gate_secs, args.fail_rate, args.conflict_rate)


if __name__ == "__main__":
    main()
