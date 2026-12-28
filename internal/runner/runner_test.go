package runner

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/iabasraza/lucid/internal/dag"
)

func TestRunnerParallelAndEarlyStart(t *testing.T) {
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
