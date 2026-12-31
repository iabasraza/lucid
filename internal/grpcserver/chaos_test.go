package grpcserver

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/iabasraza/lucid/internal/broker"
	"github.com/iabasraza/lucid/internal/dag"
	lucidv1 "github.com/iabasraza/lucid/internal/proto/lucidv1"
)

// TestChaosWorkerCrashAndLeaseRecovery simulates Worker 1 claiming a job over
// bidirectional gRPC and dying mid-flight without completing it. After lease
// expiry, the coordinator re-queues the job and Worker 2 finishes attempt 2.
func TestChaosWorkerCrashAndLeaseRecovery(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	b := broker.New(broker.Options{
		LeaseTTL:    120 * time.Millisecond,
		MaxAttempts: 2,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.RunLeaseReaper(ctx, 25*time.Millisecond)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gs := NewGRPCServer(Options{Broker: b, Logger: logger})
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial grpc: %v", err)
	}
	defer conn.Close()
	client := lucidv1.NewWorkerServiceClient(conn)

	p := &dag.Pipeline{
		Name: "chaos-demo",
		Steps: []dag.Step{
			{ID: "build", Run: "echo recovered-by-worker-2"},
		},
	}
	g, err := dag.Build(p)
	if err != nil {
		t.Fatal(err)
	}
	run, err := b.Submit(g)
	if err != nil {
		t.Fatal(err)
	}

	// Worker 1 connects, claims attempt 1, then abruptly disconnects (simulating crash).
	w1Ctx, w1Cancel := context.WithCancel(context.Background())
	s1, err := client.Connect(w1Ctx)
	if err != nil {
		t.Fatalf("worker1 connect: %v", err)
	}
	if err := s1.Send(&lucidv1.WorkerMessage{
		Payload: &lucidv1.WorkerMessage_Hello{Hello: &lucidv1.WorkerHello{WorkerId: "worker-crashed"}},
	}); err != nil {
		t.Fatalf("worker1 hello: %v", err)
	}
	if err := s1.Send(&lucidv1.WorkerMessage{
		Payload: &lucidv1.WorkerMessage_Ready{Ready: &lucidv1.WorkerReady{}},
	}); err != nil {
		t.Fatalf("worker1 ready: %v", err)
	}
	msg1, err := s1.Recv()
	if err != nil {
		t.Fatalf("worker1 recv assign: %v", err)
	}
	assign1 := msg1.GetAssign()
	if assign1 == nil || assign1.GetAttempt() != 1 {
		t.Fatalf("expected attempt 1 assignment, got %+v", msg1)
	}
	// Simulate sudden worker crash: cancel stream immediately without sending Complete.
	w1Cancel()

	// Wait for lease expiry + reaper to re-queue the job.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if b.Stats().LeasesRequeued >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if b.Stats().LeasesRequeued != 1 {
		t.Fatalf("expected LeasesRequeued=1 after worker1 crash, got %d", b.Stats().LeasesRequeued)
	}

	// Worker 2 connects, receives attempt 2, streams a log line, and completes the job.
	w2Ctx, w2Cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer w2Cancel()
	s2, err := client.Connect(w2Ctx)
	if err != nil {
		t.Fatalf("worker2 connect: %v", err)
	}
	if err := s2.Send(&lucidv1.WorkerMessage{
		Payload: &lucidv1.WorkerMessage_Hello{Hello: &lucidv1.WorkerHello{WorkerId: "worker-healthy"}},
	}); err != nil {
		t.Fatalf("worker2 hello: %v", err)
	}
	if err := s2.Send(&lucidv1.WorkerMessage{
		Payload: &lucidv1.WorkerMessage_Ready{Ready: &lucidv1.WorkerReady{}},
	}); err != nil {
		t.Fatalf("worker2 ready: %v", err)
	}
	msg2, err := s2.Recv()
	if err != nil {
		t.Fatalf("worker2 recv assign: %v", err)
	}
	assign2 := msg2.GetAssign()
	if assign2 == nil || assign2.GetAttempt() != 2 {
		t.Fatalf("expected attempt 2 assignment, got %+v", msg2)
	}
	if assign2.GetLeaseId() == assign1.GetLeaseId() {
		t.Fatal("expected a fresh fencing lease_id for attempt 2")
	}

	_ = s2.Send(&lucidv1.WorkerMessage{
		Payload: &lucidv1.WorkerMessage_LogChunk{LogChunk: &lucidv1.LogChunk{
			JobId:   assign2.GetJobId(),
			LeaseId: assign2.GetLeaseId(),
			Stream:  "stdout",
			Lines:   []string{"recovered-by-worker-2"},
		}},
	})
	if err := s2.Send(&lucidv1.WorkerMessage{
		Payload: &lucidv1.WorkerMessage_Complete{Complete: &lucidv1.JobComplete{
			JobId:    assign2.GetJobId(),
			LeaseId:  assign2.GetLeaseId(),
			Status:   string(broker.JobSucceeded),
			ExitCode: 0,
		}},
	}); err != nil {
		t.Fatalf("worker2 complete: %v", err)
	}

	// Verify run succeeds cleanly under worker-healthy.
	doneDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(doneDeadline) {
		got, _ := b.GetRun(run.ID)
		if got.Status == broker.RunSucceeded {
			if got.Jobs["build"].WorkerID != "worker-healthy" {
				t.Fatalf("expected worker-healthy, got %q", got.Jobs["build"].WorkerID)
			}
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("run did not reach RunSucceeded after worker2 recovery")
}
