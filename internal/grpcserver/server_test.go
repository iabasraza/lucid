package grpcserver

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iabasraza/lucid/internal/artifacts"
	"github.com/iabasraza/lucid/internal/broker"
	"github.com/iabasraza/lucid/internal/container"
	"github.com/iabasraza/lucid/internal/dag"
	"github.com/iabasraza/lucid/internal/worker"
)

func startTestStack(t *testing.T, withArtifacts bool) (addr string, b *broker.Broker, stop func()) {
	t.Helper()
	b = broker.New(broker.Options{LeaseTTL: 5 * time.Second, MaxAttempts: 2})
	var art *artifacts.Store
	if withArtifacts {
		var err error
		art, err = artifacts.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	gs := NewGRPCServer(Options{Broker: b, Artifacts: art, Logger: logger})
	go func() { _ = gs.Serve(lis) }()
	return lis.Addr().String(), b, func() {
		gs.Stop()
		_ = lis.Close()
	}
}

func waitRunStatus(t *testing.T, b *broker.Broker, runID string, want broker.RunStatus, timeout time.Duration) *broker.Run {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		r, err := b.GetRun(runID)
		if err == nil && r.Status == want {
			return r
		}
		time.Sleep(15 * time.Millisecond)
	}
	r, _ := b.GetRun(runID)
	t.Fatalf("run %s did not reach %s within %s (got %s)", runID, want, timeout, r.Status)
	return nil
}

func TestGRPCStreamingRemoteArtifactHandoff(t *testing.T) {
	addr, b, stop := startTestStack(t, true)
	defer stop()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Two workers with completely isolated working directories prove remote
	// artifact upload/download works across machines without shared disk.
	dirA := t.TempDir()
	dirB := t.TempDir()

	doneA := make(chan struct{})
	doneB := make(chan struct{})
	go func() {
		defer close(doneA)
		_ = worker.New(worker.Options{GRPCAddr: addr, WorkerID: "worker-a", WorkDir: dirA, Logger: logger}).Run(ctx)
	}()
	go func() {
		defer close(doneB)
		_ = worker.New(worker.Options{GRPCAddr: addr, WorkerID: "worker-b", WorkDir: dirB, Logger: logger}).Run(ctx)
	}()

	g, err := dag.Parse([]byte(`
name: remote-artifacts
steps:
  - id: build
    run: mkdir -p dist && echo "artifact-payload-ok" > dist/app.txt
    outputs: [dist/app.txt]
  - id: verify
    needs: [build]
    run: cat dist/app.txt
`))
	if err != nil {
		t.Fatal(err)
	}
	run, err := b.Submit(g)
	if err != nil {
		t.Fatal(err)
	}

	waitRunStatus(t, b, run.ID, broker.RunSucceeded, 5*time.Second)

	history, _, unsub, err := b.Subscribe(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	unsub()

	var sawPayload, sawUploaded bool
	for _, ev := range history {
		if ev.StepID == "verify" && strings.Contains(ev.Line, "artifact-payload-ok") {
			sawPayload = true
		}
		if ev.StepID == "build" && strings.Contains(ev.Line, "uploaded 1 artifact file") {
			sawUploaded = true
		}
	}
	if !sawUploaded || !sawPayload {
		t.Fatalf("expected artifact upload and downstream read; sawUploaded=%v sawPayload=%v logs=%+v", sawUploaded, sawPayload, history)
	}

	cancel()
	<-doneA
	<-doneB
}

func TestGRPCCancelPushStopsJobImmediately(t *testing.T) {
	addr, b, stop := startTestStack(t, false)
	defer stop()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = worker.New(worker.Options{
			GRPCAddr:          addr,
			WorkerID:          "worker-cancel",
			WorkDir:           t.TempDir(),
			HeartbeatInterval: 5 * time.Second, // prove cancel arrives via push, not heartbeat polling
			Logger:            logger,
		}).Run(ctx)
	}()

	g, err := dag.Parse([]byte(`
name: cancel-push
steps:
  - id: sleeper
    run: echo started && sleep 30
`))
	if err != nil {
		t.Fatal(err)
	}
	run, err := b.Submit(g)
	if err != nil {
		t.Fatal(err)
	}

	// Wait until the job is actively running and has emitted "started".
	history, ch, unsub, err := b.Subscribe(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer unsub()
	sawStarted := false
	for _, ev := range history {
		if strings.Contains(ev.Line, "started") {
			sawStarted = true
			break
		}
	}
	timeout := time.After(5 * time.Second)
	for !sawStarted {
		select {
		case ev := <-ch:
			if strings.Contains(ev.Line, "started") {
				sawStarted = true
			}
		case <-timeout:
			t.Fatal("timed out waiting for sleeper job to start")
		}
	}

	cancelStart := time.Now()
	if err := b.CancelRun(run.ID); err != nil {
		t.Fatal(err)
	}

	finalRun := waitRunStatus(t, b, run.ID, broker.RunCancelled, 2*time.Second)
	if time.Since(cancelStart) > 2*time.Second {
		t.Fatalf("cancel took too long: %s", time.Since(cancelStart))
	}
	if finalRun.Jobs["sleeper"].Status != broker.JobCancelled {
		t.Fatalf("expected JobCancelled, got %s", finalRun.Jobs["sleeper"].Status)
	}

	cancel()
	<-done
}

func TestGRPCContainerStepWithArtifacts(t *testing.T) {
	if !container.Available(context.Background()) {
		t.Skip("docker daemon not available")
	}
	addr, b, stop := startTestStack(t, true)
	defer stop()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	workDir := t.TempDir()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = worker.New(worker.Options{GRPCAddr: addr, WorkerID: "worker-docker", WorkDir: workDir, Logger: logger}).Run(ctx)
	}()

	g, err := dag.Parse([]byte(`
name: docker-grpc
steps:
  - id: boxed
    image: alpine:latest
    cpus: "0.5"
    memory: 64m
    run: echo -n "inside-alpine" > out.txt && cat out.txt
    outputs: [out.txt]
`))
	if err != nil {
		t.Fatal(err)
	}
	run, err := b.Submit(g)
	if err != nil {
		t.Fatal(err)
	}

	waitRunStatus(t, b, run.ID, broker.RunSucceeded, 30*time.Second)

	got, err := os.ReadFile(filepath.Join(workDir, "out.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "inside-alpine" {
		t.Fatalf("out.txt = %q, want %q", string(got), "inside-alpine")
	}

	cancel()
	<-done
}
