package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iabasraza/lucid/internal/dag"
)

func TestBrokerDiamondDAGFlow(t *testing.T) {
	p := &dag.Pipeline{
		Name: "diamond",
		Steps: []dag.Step{
			{ID: "a", Run: "echo a"},
			{ID: "b", Needs: []string{"a"}, Run: "echo b"},
			{ID: "c", Needs: []string{"a"}, Run: "echo c"},
			{ID: "d", Needs: []string{"b", "c"}, Run: "echo d"},
		},
	}
	g, err := dag.Build(p)
	if err != nil {
		t.Fatal(err)
	}

	b := New(Options{LeaseTTL: 5 * time.Second, MaxAttempts: 2})
	run, err := b.Submit(g)
	if err != nil {
		t.Fatal(err)
	}

	jobA, ok := b.Claim("w1")
	if !ok || jobA.StepID != "a" {
		t.Fatalf("expected job a, got %+v (%v)", jobA, ok)
	}
	if _, ok := b.Claim("w2"); ok {
		t.Fatal("expected queue empty while a is running")
	}

	if err := b.AppendLog(jobA.ID, jobA.LeaseID, "stdout", "hello from a"); err != nil {
		t.Fatal(err)
	}
	if err := b.Complete(jobA.ID, jobA.LeaseID, CompleteRequest{LeaseID: jobA.LeaseID, Status: JobSucceeded}); err != nil {
		t.Fatal(err)
	}

	// Completing a unlocks b and c concurrently.
	j1, ok1 := b.Claim("w1")
	j2, ok2 := b.Claim("w2")
	if !ok1 || !ok2 {
		t.Fatalf("expected both b and c queued after a, got %v %v", ok1, ok2)
	}
	_ = b.Complete(j1.ID, j1.LeaseID, CompleteRequest{LeaseID: j1.LeaseID, Status: JobSucceeded})
	if _, ok := b.Claim("w1"); ok {
		t.Fatal("expected d to wait until both b and c finish")
	}
	_ = b.Complete(j2.ID, j2.LeaseID, CompleteRequest{LeaseID: j2.LeaseID, Status: JobSucceeded})

	jobD, ok := b.Claim("w1")
	if !ok || jobD.StepID != "d" {
		t.Fatalf("expected job d, got %+v (%v)", jobD, ok)
	}
	_ = b.Complete(jobD.ID, jobD.LeaseID, CompleteRequest{LeaseID: jobD.LeaseID, Status: JobSucceeded})

	got, err := b.GetRun(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != RunSucceeded {
		t.Fatalf("expected RunSucceeded, got %s", got.Status)
	}
}

func TestBrokerLeaseExpiryRequeueAndExhaustion(t *testing.T) {
	p := &dag.Pipeline{
		Name: "lease-fail",
		Steps: []dag.Step{
			{ID: "job1", Run: "echo work"},
			{ID: "child", Needs: []string{"job1"}, Run: "echo child"},
		},
	}
	g, err := dag.Build(p)
	if err != nil {
		t.Fatal(err)
	}

	b := New(Options{LeaseTTL: 50 * time.Millisecond, MaxAttempts: 2})
	run, _ := b.Submit(g)

	// Worker 1 claims attempt 1 and crashes (never completes or heartbeats).
	j1, ok := b.Claim("dead-worker")
	if !ok || j1.Attempt != 1 {
		t.Fatalf("expected attempt 1, got %+v", j1)
	}

	reaped := b.ReapExpiredLeases(time.Now().UTC().Add(time.Second))
	if reaped != 1 {
		t.Fatalf("expected 1 reaped lease, got %d", reaped)
	}

	// Old lease must now be rejected.
	if err := b.Complete(j1.ID, j1.LeaseID, CompleteRequest{LeaseID: j1.LeaseID, Status: JobSucceeded}); !errors.Is(err, ErrLeaseMismatch) {
		t.Fatalf("expected ErrLeaseMismatch, got %v", err)
	}

	// Worker 2 claims attempt 2 and also crashes.
	j2, ok := b.Claim("dead-worker-2")
	if !ok || j2.Attempt != 2 {
		t.Fatalf("expected attempt 2, got %+v", j2)
	}
	b.ReapExpiredLeases(time.Now().UTC().Add(2 * time.Second))

	got, _ := b.GetRun(run.ID)
	if got.Status != RunFailed {
		t.Fatalf("expected RunFailed after exhausted attempts, got %s", got.Status)
	}
	if got.Jobs["child"].Status != JobSkipped {
		t.Fatalf("expected child skipped, got %s", got.Jobs["child"].Status)
	}
	if b.Stats().LeasesRequeued != 1 {
		t.Fatalf("expected LeasesRequeued=1, got %d", b.Stats().LeasesRequeued)
	}
}

func TestBrokerCancelAndSubscribe(t *testing.T) {
	p := &dag.Pipeline{
		Name: "cancel-test",
		Steps: []dag.Step{
			{ID: "a", Run: "sleep 10"},
			{ID: "b", Run: "echo never"},
		},
	}
	g, _ := dag.Build(p)
	b := New(Options{LeaseTTL: time.Second, MaxAttempts: 1})
	run, _ := b.Submit(g)

	hist, ch, unsub, err := b.Subscribe(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer unsub()
	if len(hist) == 0 {
		t.Fatal("expected initial submission event in history")
	}

	jobA, ok := b.Claim("w1")
	if !ok {
		t.Fatal("expected job a")
	}
	if err := b.CancelRun(run.ID); err != nil {
		t.Fatal(err)
	}

	hb, err := b.Heartbeat(jobA.ID, jobA.LeaseID, "w1")
	if err != nil || !hb.Cancelled {
		t.Fatalf("expected cancelled heartbeat, got %+v (%v)", hb, err)
	}

	select {
	case ev := <-ch:
		if ev.RunID != run.ID {
			t.Fatalf("unexpected run id in event: %s", ev.RunID)
		}
	case <-time.After(time.Second):
		t.Fatal("expected live log event on subscriber channel")
	}
}

type fakePersistence struct {
	runs map[string]PersistedRun
}

func (f *fakePersistence) SaveRun(_ context.Context, run *Run, dependents map[string][]string) error {
	if f.runs == nil {
		f.runs = make(map[string]PersistedRun)
	}
	f.runs[run.ID] = PersistedRun{Run: cloneRun(run), Dependents: dependents}
	return nil
}
func (f *fakePersistence) UpdateRunStatus(_ context.Context, runID string, status RunStatus, finishedAt time.Time) error {
	pr := f.runs[runID]
	pr.Run.Status = status
	pr.Run.FinishedAt = finishedAt
	f.runs[runID] = pr
	return nil
}
func (f *fakePersistence) SaveJob(_ context.Context, job *Job) error {
	pr := f.runs[job.RunID]
	pr.Run.Jobs[job.StepID] = cloneJob(job)
	f.runs[job.RunID] = pr
	return nil
}
func (f *fakePersistence) AppendLog(_ context.Context, ev LogEvent) error {
	pr := f.runs[ev.RunID]
	pr.Logs = append(pr.Logs, ev)
	f.runs[ev.RunID] = pr
	return nil
}
func (f *fakePersistence) LoadRuns(_ context.Context) ([]PersistedRun, error) {
	out := make([]PersistedRun, 0, len(f.runs))
	for _, pr := range f.runs {
		out = append(out, PersistedRun{Run: cloneRun(pr.Run), Dependents: pr.Dependents, Logs: pr.Logs})
	}
	return out, nil
}

func TestBrokerRecoverAfterRestart(t *testing.T) {
	fp := &fakePersistence{}
	p := &dag.Pipeline{
		Name: "durable",
		Steps: []dag.Step{
			{ID: "first", Run: "echo 1"},
			{ID: "second", Needs: []string{"first"}, Run: "echo 2"},
		},
	}
	g, _ := dag.Build(p)

	b1 := New(Options{Store: fp, LeaseTTL: time.Second, MaxAttempts: 2})
	run, err := b1.Submit(g)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate coordinator restart with a brand new Broker pointing to the same Store.
	b2 := New(Options{Store: fp, LeaseTTL: time.Second, MaxAttempts: 2})
	n, err := b2.Recover(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("Recover got (%d, %v), want (1, nil)", n, err)
	}

	j1, ok := b2.Claim("w1")
	if !ok || j1.StepID != "first" {
		t.Fatalf("expected recovered job 'first', got %+v (%v)", j1, ok)
	}
	if err := b2.Complete(j1.ID, j1.LeaseID, CompleteRequest{LeaseID: j1.LeaseID, Status: JobSucceeded}); err != nil {
		t.Fatal(err)
	}
	j2, ok := b2.Claim("w1")
	if !ok || j2.StepID != "second" {
		t.Fatalf("expected 'second' unlocked after recovery, got %+v (%v)", j2, ok)
	}
	_ = b2.Complete(j2.ID, j2.LeaseID, CompleteRequest{LeaseID: j2.LeaseID, Status: JobSucceeded})

	got, _ := b2.GetRun(run.ID)
	if got.Status != RunSucceeded {
		t.Fatalf("expected RunSucceeded after recovery, got %s", got.Status)
	}
}
