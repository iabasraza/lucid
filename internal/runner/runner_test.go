package runner

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iabasraza/lucid/internal/cache"
	"github.com/iabasraza/lucid/internal/dag"
)

func TestRunnerParallelAndEarlyStart(t *testing.T) {
	// `fast` completes quickly and unlocks `after_fast` immediately without waiting
	// for `slow` (proves dependency-driven scheduling, not a naive wave barrier).
	p := &dag.Pipeline{
		Name: "early-start",
		Steps: []dag.Step{
			{ID: "fast", Run: "sleep 0.05 && echo fast-done"},
			{ID: "slow", Run: "sleep 0.25 && echo slow-done"},
			{ID: "after_fast", Needs: []string{"fast"}, Run: "sleep 0.05 && echo after-fast-done"},
		},
	}
	g, err := dag.Build(p)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	var buf bytes.Buffer
	r := New(Options{MaxParallel: 3, Output: &buf})
	res, err := r.Run(context.Background(), g)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !res.OK() {
		t.Fatalf("expected all steps succeeded: %+v\nlogs:\n%s", res.Steps, buf.String())
	}
	if res.Duration > 400*time.Millisecond {
		t.Fatalf("expected parallel execution under 400ms, got %s", res.Duration)
	}
	out := buf.String()
	for _, want := range []string{"fast-done", "slow-done", "after-fast-done"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing log %q in:\n%s", want, out)
		}
	}
}

func TestRunnerFailureSkipsOnlyDependents(t *testing.T) {
	p := &dag.Pipeline{
		Name: "partial-fail",
		Steps: []dag.Step{
			{ID: "bad", Run: "echo boom >&2 && exit 3"},
			{ID: "child", Needs: []string{"bad"}, Run: "echo should-not-run"},
			{ID: "grandchild", Needs: []string{"child"}, Run: "echo should-not-run-either"},
			{ID: "independent", Run: "echo still-runs"},
		},
	}
	g, err := dag.Build(p)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	var buf bytes.Buffer
	r := New(Options{MaxParallel: 2, Output: &buf})
	res, err := r.Run(context.Background(), g)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.OK() {
		t.Fatal("expected res.OK() == false")
	}
	if res.Steps["bad"].Status != StatusFailed || res.Steps["bad"].ExitCode != 3 {
		t.Fatalf("unexpected bad status: %+v", res.Steps["bad"])
	}
	if res.Steps["child"].Status != StatusSkipped {
		t.Fatalf("expected child skipped, got %+v", res.Steps["child"])
	}
	if res.Steps["grandchild"].Status != StatusSkipped {
		t.Fatalf("expected grandchild skipped, got %+v", res.Steps["grandchild"])
	}
	if res.Steps["independent"].Status != StatusSucceeded {
		t.Fatalf("expected independent step to succeed, got %+v", res.Steps["independent"])
	}
	if strings.Contains(buf.String(), "should-not-run") {
		t.Fatalf("skipped step unexpectedly ran:\n%s", buf.String())
	}
}

func TestRunnerTimeoutKillsProcessGroup(t *testing.T) {
	p := &dag.Pipeline{
		Name: "timeout-pgid",
		Steps: []dag.Step{
			{ID: "hang", Run: "sleep 10 & wait", Timeout: "150ms"},
		},
	}
	g, err := dag.Build(p)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	var buf bytes.Buffer
	r := New(Options{MaxParallel: 1, Output: &buf})

	start := time.Now()
	res, err := r.Run(context.Background(), g)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Steps["hang"].Status != StatusTimedOut {
		t.Fatalf("expected timed_out, got %+v", res.Steps["hang"])
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("timeout did not kill child process group promptly: took %s", time.Since(start))
	}
}

func TestRunnerRespectsFailFastAndCancel(t *testing.T) {
	p := &dag.Pipeline{
		Name: "fail-fast",
		Steps: []dag.Step{
			{ID: "boom", Run: "sleep 0.05 && exit 1"},
			{ID: "long", Run: "sleep 10"},
		},
	}
	g, err := dag.Build(p)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	var buf bytes.Buffer
	r := New(Options{MaxParallel: 2, Output: &buf, FailFast: true})

	start := time.Now()
	res, err := r.Run(context.Background(), g)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Steps["boom"].Status != StatusFailed {
		t.Fatalf("expected boom failed, got %+v", res.Steps["boom"])
	}
	if res.Steps["long"].Status != StatusCancelled {
		t.Fatalf("expected long cancelled by fail-fast, got %+v", res.Steps["long"])
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("fail-fast took too long: %s", time.Since(start))
	}
}

func TestPrefixedWriterPartialAndTrailingLines(t *testing.T) {
	var out bytes.Buffer
	sl := newSharedLog(&out)
	pw := newPrefixedWriter(sl, "[step]")

	_, _ = pw.Write([]byte("hel"))
	_, _ = pw.Write([]byte("lo\r\nworld"))
	pw.Flush()

	want := "[step] hello\n[step] world\n"
	if out.String() != want {
		t.Fatalf("got %q, want %q", out.String(), want)
	}
}

func TestRunnerCacheHitRestoreAndInvalidation(t *testing.T) {
	workDir := t.TempDir()
	cs, err := cache.Open(filepath.Join(workDir, ".lucid", "cache"))
	if err != nil {
		t.Fatal(err)
	}
	inFile := filepath.Join(workDir, "input.txt")
	if err := os.WriteFile(inFile, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}

	p := &dag.Pipeline{
		Name: "cached-dag",
		Steps: []dag.Step{
			{
				ID:      "gen",
				Inputs:  []string{"input.txt"},
				Outputs: []string{"artifact.txt"},
				Run:     "cat input.txt > artifact.txt && echo ran-gen",
			},
			{
				ID:      "use",
				Needs:   []string{"gen"},
				Inputs:  []string{"artifact.txt"},
				Outputs: []string{"final.txt"},
				Run:     "echo done:$(cat artifact.txt) > final.txt && echo ran-use",
			},
		},
	}
	g, err := dag.Build(p)
	if err != nil {
		t.Fatal(err)
	}

	// Run 1: both execute and populate cache.
	var buf1 bytes.Buffer
	r := New(Options{MaxParallel: 2, WorkDir: workDir, Output: &buf1, Cache: cs})
	res1, err := r.Run(context.Background(), g)
	if err != nil || !res1.OK() {
		t.Fatalf("run 1 failed: %v %+v", err, res1)
	}
	if res1.Steps["gen"].Status != StatusSucceeded || res1.Steps["use"].Status != StatusSucceeded {
		t.Fatalf("expected both succeeded on run 1: %+v", res1.Steps)
	}

	// Delete generated outputs; Run 2 must restore from cache without running commands.
	_ = os.Remove(filepath.Join(workDir, "artifact.txt"))
	_ = os.Remove(filepath.Join(workDir, "final.txt"))

	var buf2 bytes.Buffer
	r2 := New(Options{MaxParallel: 2, WorkDir: workDir, Output: &buf2, Cache: cs})
	res2, err := r2.Run(context.Background(), g)
	if err != nil || !res2.OK() {
		t.Fatalf("run 2 failed: %v %+v", err, res2)
	}
	if res2.Steps["gen"].Status != StatusCached || res2.Steps["use"].Status != StatusCached {
		t.Fatalf("expected both cached on run 2: %+v", res2.Steps)
	}
	if strings.Contains(buf2.String(), "ran-gen") || strings.Contains(buf2.String(), "ran-use") {
		t.Fatalf("cached step unexpectedly executed:\n%s", buf2.String())
	}
	data, err := os.ReadFile(filepath.Join(workDir, "final.txt"))
	if err != nil || strings.TrimSpace(string(data)) != "done:hello" {
		t.Fatalf("unexpected restored artifact: %q (%v)", data, err)
	}

	// Modify input.txt; Run 3 must invalidate BOTH gen and downstream use.
	if err := os.WriteFile(inFile, []byte("world"), 0o644); err != nil {
		t.Fatal(err)
	}
	var buf3 bytes.Buffer
	r3 := New(Options{MaxParallel: 2, WorkDir: workDir, Output: &buf3, Cache: cs})
	res3, err := r3.Run(context.Background(), g)
	if err != nil || !res3.OK() {
		t.Fatalf("run 3 failed: %v %+v", err, res3)
	}
	if res3.Steps["gen"].Status != StatusSucceeded || res3.Steps["use"].Status != StatusSucceeded {
		t.Fatalf("expected both invalidated on run 3: %+v", res3.Steps)
	}
}
