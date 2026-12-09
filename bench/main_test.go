package main

import (
	"os/exec"
	"reflect"
	"testing"
	"time"
)

func TestGateCommand(t *testing.T) {
	if got := gateCommand(0); got != "set -- BAD_*; test ! -e $1" {
		t.Fatalf("gateSecs=0: got %q", got)
	}
	if got := gateCommand(-1); got != "set -- BAD_*; test ! -e $1" {
		t.Fatalf("gateSecs=-1: got %q", got)
	}
	if got := gateCommand(1.5); got != "sleep 1.500 && set -- BAD_*; test ! -e $1" {
		t.Fatalf("gateSecs=1.5: got %q", got)
	}
}

func TestClassifyCommitAndPayload(t *testing.T) {
	if got := classifyCommit(1, 0, 0); got != commitClean {
		t.Fatalf("expected clean, got %v", got)
	}
	if got := classifyCommit(20, 20, 0); got != commitFail {
		t.Fatalf("expected fail at period boundary, got %v", got)
	}
	// Conflict takes precedence when both periods align on the same seq.
	if got := classifyCommit(20, 20, 20); got != commitConflict {
		t.Fatalf("expected conflict precedence, got %v", got)
	}

	name, _ := commitPayload(3, 1, commitConflict)
	if name != "shared_hot.txt" {
		t.Fatalf("unexpected conflict filename %q", name)
	}
	name, _ = commitPayload(3, 1, commitFail)
	if name != "BAD_03_01.txt" {
		t.Fatalf("unexpected fail filename %q", name)
	}
	name, _ = commitPayload(3, 1, commitClean)
	if name != "agent_03_01.txt" {
		t.Fatalf("unexpected clean filename %q", name)
	}
}

func TestParseBatchSizes(t *testing.T) {
	got, err := parseBatchSizes("4, 16, , 64")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !reflect.DeepEqual(got, []int{4, 16, 64}) {
		t.Fatalf("got %v", got)
	}
	for _, bad := range []string{"", "0", "-4", "abc"} {
		if _, err := parseBatchSizes(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestParseStatusCounts(t *testing.T) {
	c, err := parseStatusCounts([]byte(`{"counts":{"queued":0,"testing":0,"landed":12,"quarantined":2}}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c.Queued != 0 || c.Testing != 0 || c.Landed != 12 || c.Quarantined != 2 {
		t.Fatalf("unexpected counts: %+v", c)
	}
	if _, err := parseStatusCounts([]byte(`not json`)); err == nil {
		t.Fatalf("expected error on invalid json")
	}
}

func TestRatePerHour(t *testing.T) {
	if got := ratePerHour(0, time.Second); got != 0 {
		t.Fatalf("count=0: got %v", got)
	}
	if got := ratePerHour(10, 0); got != 0 {
		t.Fatalf("dur=0: got %v", got)
	}
	if got := ratePerHour(60, time.Minute); got != 3600 {
		t.Fatalf("60/min: got %v, want 3600", got)
	}
}

func TestRunBenchEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("git-mq"); err != nil {
		t.Skip("git-mq binary not on PATH")
	}
	res, err := runBench(benchConfig{
		agents:          2,
		commitsPerAgent: 2,
		batchSize:       2,
		gateSecs:        0,
		failRate:        0.25,
		conflictRate:    0,
	})
	if err != nil {
		t.Fatalf("runBench failed: %v", err)
	}
	if res.landed != 3 || res.quarantined != 1 {
		t.Fatalf("got landed=%d quarantined=%d, want 3 and 1", res.landed, res.quarantined)
	}
}
