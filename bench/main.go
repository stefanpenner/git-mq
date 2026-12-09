// Benchmark git-mq orchestration overhead, gate scaling, and failure/conflict interference.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type benchConfig struct {
	agents          int
	commitsPerAgent int
	batchSize       int
	gateSecs        float64
	failRate        float64
	conflictRate    float64
}

type benchResult struct {
	batchSize   int
	agents      int
	landed      int
	quarantined int
	batches     int
	submitDur   time.Duration
	drainDur    time.Duration
}

type commitKind uint8

const (
	commitClean commitKind = iota
	commitFail
	commitConflict
)

type mqCounts struct {
	Queued      int `json:"queued"`
	Testing     int `json:"testing"`
	Landed      int `json:"landed"`
	Quarantined int `json:"quarantined"`
}

func main() {
	suite := flag.Bool("suite", false, "run the ~3-minute README claim verification suite")
	agents := flag.Int("agents", 20, "number of parallel agent worktrees")
	commits := flag.Int("commits-per-agent", 5, "commits submitted per agent")
	batchSizesFlag := flag.String("batch-sizes", "4,16,32,64", "comma-separated batch sizes")
	gateSecs := flag.Float64("gate-secs", 0, "simulated gate duration in seconds")
	failRate := flag.Float64("fail-rate", 0, "fraction of commits failing the gate (0..1)")
	conflictRate := flag.Float64("conflict-rate", 0, "fraction of commits causing merge conflicts (0..1)")
	flag.Parse()

	if *suite {
		if err := runSuite(); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	batchSizes, err := parseBatchSizes(*batchSizesFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Benchmarking git-mq: %d parallel agents x %d commits (gate_secs=%.2f, fail_rate=%.3f, conflict_rate=%.3f):\n",
		*agents, *commits, *gateSecs, *failRate, *conflictRate)
	for _, bs := range batchSizes {
		cfg := benchConfig{
			agents:          *agents,
			commitsPerAgent: *commits,
			batchSize:       bs,
			gateSecs:        *gateSecs,
			failRate:        *failRate,
			conflictRate:    *conflictRate,
		}
		res, err := runBench(cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		printResult(res, cfg.gateSecs)
	}
}

func runSuite() error {
	steps := []struct {
		title string
		cfg   benchConfig
	}{
		{"=== 1/4: Pure orchestration overhead (gate=0s, 20 agents x 5 commits = 100) ===", benchConfig{20, 5, 4, 0, 0, 0}},
		{"", benchConfig{20, 5, 16, 0, 0, 0}},
		{"", benchConfig{20, 5, 64, 0, 0, 0}},
		{"\n=== 2/4: Warm cache-hit gate (gate=2s, batch_size=16, 16 agents x 2 commits = 32) ===", benchConfig{16, 2, 16, 2, 0, 0}},
		{"\n=== 3/4: Incremental warm gate (gate=15s, batch_size=16, 16 agents x 2 commits = 32) ===", benchConfig{16, 2, 16, 15, 0, 0}},
		{"\n=== 4/4: 1-minute build gate (gate=60s, batch_size=16, 16 agents x 2 commits = 32) ===", benchConfig{16, 2, 16, 60, 0, 0}},
	}
	for _, s := range steps {
		if s.title != "" {
			fmt.Println(s.title)
		}
		res, err := runBench(s.cfg)
		if err != nil {
			return err
		}
		printResult(res, s.cfg.gateSecs)
	}
	return nil
}

func runBench(cfg benchConfig) (benchResult, error) {
	root, mainRepo, worktrees, err := setupRepo(cfg)
	if err != nil {
		return benchResult{}, err
	}
	defer os.RemoveAll(root)

	submitDur, err := submitAll(worktrees, cfg)
	if err != nil {
		return benchResult{}, err
	}

	return drainAll(mainRepo, cfg, submitDur)
}

func setupRepo(cfg benchConfig) (string, string, []string, error) {
	root, err := os.MkdirTemp("", "git-mq-bench-*")
	if err != nil {
		return "", "", nil, err
	}
	cleanup := func(e error) (string, string, []string, error) {
		_ = os.RemoveAll(root)
		return "", "", nil, e
	}

	origin := filepath.Join(root, "origin.git")
	mainRepo := filepath.Join(root, "repo")
	wtsDir := filepath.Join(root, "wts")
	if err := os.MkdirAll(wtsDir, 0o755); err != nil {
		return cleanup(err)
	}

	if _, err := runCmd(root, "git", "init", "--bare", "--initial-branch=main", origin); err != nil {
		return cleanup(err)
	}
	if _, err := runCmd(root, "git", "clone", origin, mainRepo); err != nil {
		return cleanup(err)
	}
	for _, kv := range [][2]string{{"user.name", "Bench"}, {"user.email", "bench@example.com"}, {"commit.gpgsign", "false"}} {
		if _, err := runCmd(mainRepo, "git", "config", kv[0], kv[1]); err != nil {
			return cleanup(err)
		}
	}

	if err := os.WriteFile(filepath.Join(mainRepo, "README.md"), []byte("bench\n"), 0o644); err != nil {
		return cleanup(err)
	}
	if err := os.WriteFile(filepath.Join(mainRepo, "shared_hot.txt"), []byte("base\n"), 0o644); err != nil {
		return cleanup(err)
	}
	mqToml := fmt.Sprintf(`[queue]
remote = "origin"
target_branch = "main"
ref_prefix = "refs/mq/queue/"
failed_prefix = "refs/mq/failed/"
batch_size = %d
adaptive_batch = false
strategy = "cherry-pick"
bisect = "binary"
push_policy = "auto"
poll_secs = 1

[[gates]]
name = "bench"
run = "%s"
timeout_secs = 120

[worktree]
mode = "persistent"
path = ""
`, cfg.batchSize, gateCommand(cfg.gateSecs))
	if err := os.WriteFile(filepath.Join(mainRepo, ".mq.toml"), []byte(mqToml), 0o644); err != nil {
		return cleanup(err)
	}
	if _, err := runCmd(mainRepo, "git", "add", "."); err != nil {
		return cleanup(err)
	}
	if _, err := runCmd(mainRepo, "git", "commit", "-m", "init"); err != nil {
		return cleanup(err)
	}
	if _, err := runCmd(mainRepo, "git", "push", "-u", "origin", "main"); err != nil {
		return cleanup(err)
	}

	worktrees := make([]string, cfg.agents)
	for i := 0; i < cfg.agents; i++ {
		wt := filepath.Join(wtsDir, fmt.Sprintf("agent-%02d", i))
		if _, err := runCmd(mainRepo, "git", "worktree", "add", "-b", fmt.Sprintf("agent-%02d", i), wt, "main"); err != nil {
			return cleanup(err)
		}
		worktrees[i] = wt
	}

	return root, mainRepo, worktrees, nil
}

func submitAll(worktrees []string, cfg benchConfig) (time.Duration, error) {
	failEvery := rateToPeriod(cfg.failRate)
	conflictEvery := rateToPeriod(cfg.conflictRate)
	errs := make([]error, len(worktrees))
	var wg sync.WaitGroup

	start := time.Now()
	for i, wt := range worktrees {
		wg.Add(1)
		go func(idx int, dir string) {
			defer wg.Done()
			for c := 0; c < cfg.commitsPerAgent; c++ {
				seq := idx*cfg.commitsPerAgent + c + 1
				name, body := commitPayload(idx, c, classifyCommit(seq, failEvery, conflictEvery))
				if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
					errs[idx] = err
					return
				}
				if _, err := runCmd(dir, "git", "add", name); err != nil {
					errs[idx] = err
					return
				}
				if _, err := runCmd(dir, "git", "commit", "-q", "-m", fmt.Sprintf("agent-%02d c%d", idx, c)); err != nil {
					errs[idx] = err
					return
				}
				if _, err := runCmd(dir, "git", "mq", "submit", "--name", fmt.Sprintf("a%02d-c%d", idx, c)); err != nil {
					errs[idx] = err
					return
				}
			}
		}(i, wt)
	}
	wg.Wait()
	dur := time.Since(start)

	for _, err := range errs {
		if err != nil {
			return dur, err
		}
	}
	return dur, nil
}

func drainAll(mainRepo string, cfg benchConfig, submitDur time.Duration) (benchResult, error) {
	totalCommits := cfg.agents * cfg.commitsPerAgent
	batches := 0
	var counts mqCounts

	start := time.Now()
	for {
		if _, err := runCmd(mainRepo, "git", "mq", "drain", "--once", "--push"); err != nil {
			return benchResult{}, err
		}
		raw, err := runCmd(mainRepo, "git", "mq", "status")
		if err != nil {
			return benchResult{}, err
		}
		counts, err = parseStatusCounts(raw)
		if err != nil {
			return benchResult{}, err
		}
		batches++
		if counts.Queued == 0 && counts.Testing == 0 {
			break
		}
		if batches > totalCommits+10 {
			return benchResult{}, fmt.Errorf("drain did not converge after %d runs", batches)
		}
	}
	drainDur := time.Since(start)

	revOut, err := runCmd(mainRepo, "git", "rev-list", "--count", "origin/main")
	if err != nil {
		return benchResult{}, err
	}
	revCount, err := strconv.Atoi(strings.TrimSpace(string(revOut)))
	if err != nil {
		return benchResult{}, err
	}

	return benchResult{
		batchSize:   cfg.batchSize,
		agents:      cfg.agents,
		landed:      revCount - 1,
		quarantined: counts.Quarantined,
		batches:     batches,
		submitDur:   submitDur,
		drainDur:    drainDur,
	}, nil
}

func gateCommand(gateSecs float64) string {
	const checkBad = "set -- BAD_*; test ! -e $1"
	if gateSecs <= 0 {
		return checkBad
	}
	return fmt.Sprintf("sleep %.3f && %s", gateSecs, checkBad)
}

func rateToPeriod(rate float64) int {
	if rate <= 0 {
		return 0
	}
	return int(math.Round(1.0 / rate))
}

func classifyCommit(seq, failEvery, conflictEvery int) commitKind {
	if conflictEvery > 0 && seq%conflictEvery == 0 {
		return commitConflict
	}
	if failEvery > 0 && seq%failEvery == 0 {
		return commitFail
	}
	return commitClean
}

func commitPayload(agentIdx, commitIdx int, kind commitKind) (string, string) {
	switch kind {
	case commitConflict:
		return "shared_hot.txt", fmt.Sprintf("conflict from agent %d c%d\n", agentIdx, commitIdx)
	case commitFail:
		return fmt.Sprintf("BAD_%02d_%02d.txt", agentIdx, commitIdx), fmt.Sprintf("bad %d %d\n", agentIdx, commitIdx)
	default:
		return fmt.Sprintf("agent_%02d_%02d.txt", agentIdx, commitIdx), fmt.Sprintf("agent %d commit %d\n", agentIdx, commitIdx)
	}
}

func parseStatusCounts(raw []byte) (mqCounts, error) {
	var payload struct {
		Counts mqCounts `json:"counts"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return mqCounts{}, err
	}
	return payload.Counts, nil
}

func parseBatchSizes(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		v, err := strconv.Atoi(p)
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("invalid batch size %q", p)
		}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no valid batch sizes provided")
	}
	return out, nil
}

func ratePerHour(count int, d time.Duration) float64 {
	if count <= 0 || d <= 0 {
		return 0
	}
	return float64(count) / d.Hours()
}

func printResult(r benchResult, gateSecs float64) {
	e2eDur := r.submitDur + r.drainDur
	drainHr := ratePerHour(r.landed, r.drainDur)
	e2eHr := ratePerHour(r.landed, e2eDur)

	extra := ""
	if r.landed > 0 && gateSecs <= 0 {
		extra = fmt.Sprintf(" | overhead=%.1fms/commit", float64(r.drainDur.Milliseconds())/float64(r.landed))
	}
	fmt.Printf("batch_size=%-2d | agents=%d landed=%-3d quarantined=%-2d | submit=%5.2fs | drain=%6.2fs (%d runs) | drain_rate=%6.0f/hr | e2e_rate=%6.0f/hr%s\n",
		r.batchSize, r.agents, r.landed, r.quarantined, r.submitDur.Seconds(), r.drainDur.Seconds(), r.batches, drainHr, e2eHr, extra)
}

func runCmd(dir, bin string, args ...string) ([]byte, error) {
	cmd := exec.Command(bin, args...)
	cmd.Dir = dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("%s %s: %w\nstdout: %s\nstderr: %s", bin, strings.Join(args, " "), err, stdout.String(), stderr.String())
	}
	return stdout.Bytes(), nil
}
