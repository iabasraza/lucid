package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/iabasraza/lucid/internal/dag"
)

var (
	// ErrRunNotFound is returned when a run ID does not exist.
	ErrRunNotFound = errors.New("run not found")
	// ErrJobNotFound is returned when a job ID does not exist.
	ErrJobNotFound = errors.New("job not found")
	// ErrLeaseMismatch is returned when a worker presents a stale or invalid lease ID.
	ErrLeaseMismatch = errors.New("invalid or expired lease")
)

const (
	// DefaultLeaseTTL is how long a worker may hold a job without heartbeating.
	DefaultLeaseTTL = 15 * time.Second
	// DefaultMaxAttempts is the total attempts allowed per job before failing.
	DefaultMaxAttempts = 2

	subscriberBufSize = 256
)

// Options configures Broker behavior.
type Options struct {
	LeaseTTL    time.Duration
	MaxAttempts int
	Store       Persistence
}

type runState struct {
	run             *Run
	dependents      map[string][]string // stepID -> child stepIDs
	remainingDeps   map[string]int      // stepID -> unfinished parent count
	upstreamFailed  map[string]bool
	cancelRequested bool
	cancelCh        chan struct{}
	logs            []LogEvent
	nextSeq         int64
	subs            map[chan LogEvent]struct{}
}

// Broker coordinates pipeline runs, dispatches leased jobs to workers,
// tracks heartbeats, re-queues expired leases, and fans out log events.
type Broker struct {
	mu          sync.Mutex
	leaseTTL    time.Duration
	maxAttempts int
	store       Persistence

	runs    map[string]*runState
	runList []string            // newest last
	jobs    map[string]*jobRef  // jobID -> owning run + job
	queue   []string            // FIFO slice of queued jobIDs
	workCh  chan struct{}       // broadcast wakeup channel closed whenever work is enqueued
	workers map[string]time.Time

	runsTotal      uint64
	jobsSucceeded  uint64
	jobsFailed     uint64
	leasesRequeued uint64
	logEventsTotal uint64
}

type jobRef struct {
	rs  *runState
	job *Job
}

// New constructs a Broker with sensible defaults.
func New(opts Options) *Broker {
	if opts.LeaseTTL <= 0 {
		opts.LeaseTTL = DefaultLeaseTTL
	}
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = DefaultMaxAttempts
	}
	return &Broker{
		leaseTTL:    opts.LeaseTTL,
		maxAttempts: opts.MaxAttempts,
		store:       opts.Store,
		runs:        make(map[string]*runState),
		jobs:        make(map[string]*jobRef),
		workCh:      make(chan struct{}),
		workers:     make(map[string]time.Time),
	}
}

// Recover loads persisted runs, jobs, and logs from Store on startup so an
// interrupted coordinator resumes without losing queued or leased work.
func (b *Broker) Recover(ctx context.Context) (int, error) {
	if b.store == nil {
		return 0, nil
	}
	loaded, err := b.store.LoadRuns(ctx)
	if err != nil {
		return 0, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	for _, pr := range loaded {
		run := pr.Run
		rs := &runState{
			run:             run,
			dependents:      pr.Dependents,
			remainingDeps:   make(map[string]int, len(run.Jobs)),
			upstreamFailed:  make(map[string]bool, len(run.Jobs)),
			cancelRequested: run.Status == RunCancelled,
			cancelCh:        make(chan struct{}),
			logs:            pr.Logs,
			subs:            make(map[chan LogEvent]struct{}),
		}
		if rs.cancelRequested {
			close(rs.cancelCh)
		}
		if len(pr.Logs) > 0 {
			rs.nextSeq = pr.Logs[len(pr.Logs)-1].Seq
		}
		// Reconstruct remainingDeps and upstreamFailed from persisted job states.
		for _, stepID := range run.Order {
			job := run.Jobs[stepID]
			if job == nil {
				continue
			}
			b.jobs[job.ID] = &jobRef{rs: rs, job: job}
			for _, dep := range job.Needs {
				depJob := run.Jobs[dep]
				if depJob == nil {
					continue
				}
				if !depJob.Status.isTerminal() {
					rs.remainingDeps[stepID]++
				} else if depJob.Status != JobSucceeded {
					rs.upstreamFailed[stepID] = true
				}
			}
			if job.Status == JobQueued {
				b.queue = append(b.queue, job.ID)
			}
		}
		b.runs[run.ID] = rs
		b.runList = append(b.runList, run.ID)
		b.runsTotal++
	}
	if len(b.queue) > 0 {
		b.notifyWorkLocked()
	}
	return len(loaded), nil
}

// Submit registers a validated DAG as a new Run and enqueues its root jobs.
func (b *Broker) Submit(g *dag.Graph) (*Run, error) {
	if g == nil {
		return nil, errors.New("graph cannot be nil")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	runID := "run-" + randomID(6)
	now := time.Now().UTC()
	run := &Run{
		ID:           runID,
		PipelineName: g.Pipeline.Name,
		Status:       RunPending,
		CreatedAt:    now,
		Order:        slices.Clone(g.Order),
		Jobs:         make(map[string]*Job, len(g.Steps)),
	}
	rs := &runState{
		run:            run,
		dependents:     make(map[string][]string, len(g.Dependents)),
		remainingDeps:  make(map[string]int, len(g.InDegree)),
		upstreamFailed: make(map[string]bool, len(g.Steps)),
		cancelCh:       make(chan struct{}),
		subs:           make(map[chan LogEvent]struct{}),
	}
	for k, v := range g.Dependents {
		rs.dependents[k] = slices.Clone(v)
	}
	for k, v := range g.InDegree {
		rs.remainingDeps[k] = v
	}

	for _, stepID := range g.Order {
		step := g.Steps[stepID]
		env := make(map[string]string, len(g.Pipeline.Env)+len(step.Env))
		maps.Copy(env, g.Pipeline.Env)
		maps.Copy(env, step.Env)

		job := &Job{
			ID:          "job-" + randomID(6),
			RunID:       runID,
			StepID:      step.ID,
			Command:     step.Run,
			Dir:         step.Dir,
			Image:       step.Image,
			CPUs:        step.CPUs,
			Memory:      step.Memory,
			Inputs:      slices.Clone(step.Inputs),
			Outputs:     slices.Clone(step.Outputs),
			Env:         env,
			Timeout:     step.ParsedTimeout,
			Needs:       slices.Clone(step.Needs),
			MaxAttempts: b.maxAttempts,
			Status:      JobWaiting,
		}
		run.Jobs[step.ID] = job
		b.jobs[job.ID] = &jobRef{rs: rs, job: job}

		if rs.remainingDeps[step.ID] == 0 {
			job.Status = JobQueued
			b.queue = append(b.queue, job.ID)
		}
	}

	b.runs[runID] = rs
	b.runList = append(b.runList, runID)
	b.runsTotal++
	if b.store != nil {
		if err := b.store.SaveRun(context.Background(), run, rs.dependents); err != nil {
			delete(b.runs, runID)
			b.runList = b.runList[:len(b.runList)-1]
			b.runsTotal--
			return nil, fmt.Errorf("persist run: %w", err)
		}
	}
	b.emitLocked(rs, "", "", "system", fmt.Sprintf("submitted pipeline %q (%d jobs)", run.PipelineName, len(run.Jobs)))
	if len(b.queue) > 0 {
		b.notifyWorkLocked()
	}
	return cloneRun(run), nil
}

// Claim leases the next queued job to workerID, or returns (nil, false) if empty.
func (b *Broker) Claim(workerID string) (*Job, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now().UTC()
	if workerID != "" {
		b.workers[workerID] = now
	}

	for len(b.queue) > 0 {
		jobID := b.queue[0]
		b.queue = b.queue[1:]

		ref, ok := b.jobs[jobID]
		if !ok || ref.job.Status != JobQueued {
			continue
		}

		ref.job.Status = JobLeased
		ref.job.WorkerID = workerID
		ref.job.LeaseID = "lease-" + randomID(6)
		ref.job.LeaseUntil = now.Add(b.leaseTTL)
		ref.job.Attempt++
		if ref.job.StartedAt.IsZero() {
			ref.job.StartedAt = now
		}
		if ref.rs.run.Status == RunPending {
			ref.rs.run.Status = RunRunning
			b.persistRunStatusLocked(ref.rs.run)
		}
		b.persistJobLocked(ref.job)

		b.emitLocked(ref.rs, ref.job.ID, ref.job.StepID, "system",
			fmt.Sprintf("leased to worker %s (attempt %d/%d)", workerID, ref.job.Attempt, ref.job.MaxAttempts))
		return cloneJob(ref.job), true
	}

	return nil, false
}

// Heartbeat renews a leased job's expiration and reports whether cancellation was requested.
func (b *Broker) Heartbeat(jobID, leaseID, workerID string) (HeartbeatResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	ref, ok := b.jobs[jobID]
	if !ok {
		return HeartbeatResponse{}, ErrJobNotFound
	}
	if ref.job.Status != JobLeased || ref.job.LeaseID != leaseID {
		return HeartbeatResponse{}, ErrLeaseMismatch
	}
	now := time.Now().UTC()
	ref.job.LeaseUntil = now.Add(b.leaseTTL)
	if workerID != "" {
		b.workers[workerID] = now
	}
	b.persistJobLocked(ref.job)
	return HeartbeatResponse{OK: true, Cancelled: ref.rs.cancelRequested}, nil
}

// AppendLog records a log line for a currently leased job and broadcasts it to subscribers.
func (b *Broker) AppendLog(jobID, leaseID, stream, line string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	ref, ok := b.jobs[jobID]
	if !ok {
		return ErrJobNotFound
	}
	if ref.job.Status != JobLeased || ref.job.LeaseID != leaseID {
		return ErrLeaseMismatch
	}
	if stream != "stdout" && stream != "stderr" {
		stream = "stdout"
	}
	b.emitLocked(ref.rs, ref.job.ID, ref.job.StepID, stream, line)
	return nil
}

// Complete finalizes a leased job and unlocks or skips dependent steps.
func (b *Broker) Complete(jobID, leaseID string, req CompleteRequest) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	ref, ok := b.jobs[jobID]
	if !ok {
		return ErrJobNotFound
	}
	if ref.job.Status != JobLeased || ref.job.LeaseID != leaseID {
		return ErrLeaseMismatch
	}
	if !req.Status.isTerminal() || req.Status == JobSkipped {
		return fmt.Errorf("invalid terminal job status %q", req.Status)
	}

	now := time.Now().UTC()
	ref.job.Status = req.Status
	ref.job.ExitCode = req.ExitCode
	ref.job.Error = req.Error
	ref.job.FinishedAt = now
	ref.job.LeaseID = ""
	ref.job.LeaseUntil = time.Time{}
	b.persistJobLocked(ref.job)

	if req.Status == JobSucceeded {
		b.jobsSucceeded++
	} else {
		b.jobsFailed++
	}

	b.emitLocked(ref.rs, ref.job.ID, ref.job.StepID, "system",
		fmt.Sprintf("finished with status=%s exit=%d", req.Status, req.ExitCode))

	b.advanceLocked(ref.rs, ref.job.StepID, req.Status == JobSucceeded, now)
	return nil
}

// CancelRun requests cancellation of all waiting, queued, and leased jobs in runID.
func (b *Broker) CancelRun(runID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	rs, ok := b.runs[runID]
	if !ok {
		return ErrRunNotFound
	}
	if rs.run.Status == RunSucceeded || rs.run.Status == RunFailed || rs.run.Status == RunCancelled {
		return nil
	}

	now := time.Now().UTC()
	if !rs.cancelRequested {
		rs.cancelRequested = true
		close(rs.cancelCh)
	}
	b.emitLocked(rs, "", "", "system", "cancellation requested")

	for _, stepID := range rs.run.Order {
		job := rs.run.Jobs[stepID]
		if job.Status == JobQueued || job.Status == JobWaiting {
			job.Status = JobCancelled
			job.FinishedAt = now
			job.Error = "run cancelled"
			b.persistJobLocked(job)
			b.emitLocked(rs, job.ID, job.StepID, "system", "cancelled before start")
		}
	}
	b.maybeFinishRunLocked(rs, now)
	return nil
}

// ReapExpiredLeases re-queues leased jobs whose workers stopped heartbeating,
// or fails them once MaxAttempts is exhausted.
func (b *Broker) ReapExpiredLeases(now time.Time) int {
	b.mu.Lock()
	defer b.mu.Unlock()

	reaped := 0
	for _, ref := range b.jobs {
		job := ref.job
		if job.Status != JobLeased || now.Before(job.LeaseUntil) {
			continue
		}
		reaped++
		prevWorker := job.WorkerID
		job.LeaseID = ""
		job.LeaseUntil = time.Time{}

		if ref.rs.cancelRequested {
			job.Status = JobCancelled
			job.FinishedAt = now
			job.Error = "run cancelled (lease expired)"
			b.persistJobLocked(job)
			b.emitLocked(ref.rs, job.ID, job.StepID, "system", "cancelled after lease expiry")
			b.advanceLocked(ref.rs, job.StepID, false, now)
			continue
		}

		if job.Attempt < job.MaxAttempts {
			job.Status = JobQueued
			job.WorkerID = ""
			b.queue = append(b.queue, job.ID)
			b.leasesRequeued++
			b.persistJobLocked(job)
			b.notifyWorkLocked()
			b.emitLocked(ref.rs, job.ID, job.StepID, "system",
				fmt.Sprintf("lease expired for worker %s; re-queued (attempt %d/%d)", prevWorker, job.Attempt, job.MaxAttempts))
		} else {
			job.Status = JobFailed
			job.FinishedAt = now
			job.Error = fmt.Sprintf("worker %s lease expired after %d attempts", prevWorker, job.Attempt)
			b.jobsFailed++
			b.persistJobLocked(job)
			b.emitLocked(ref.rs, job.ID, job.StepID, "system", job.Error)
			b.advanceLocked(ref.rs, job.StepID, false, now)
		}
	}
	return reaped
}

// RunLeaseReaper periodically checks for expired worker leases until ctx is cancelled.
func (b *Broker) RunLeaseReaper(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			b.ReapExpiredLeases(now.UTC())
		}
	}
}

// GetRun returns a safe copy of runID.
func (b *Broker) GetRun(runID string) (*Run, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rs, ok := b.runs[runID]
	if !ok {
		return nil, ErrRunNotFound
	}
	return cloneRun(rs.run), nil
}

// ListRuns returns safe copies of all runs, newest first.
func (b *Broker) ListRuns() []*Run {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]*Run, 0, len(b.runList))
	for i := len(b.runList) - 1; i >= 0; i-- {
		out = append(out, cloneRun(b.runs[b.runList[i]].run))
	}
	return out
}

// Subscribe returns existing log history for runID plus a live event channel
// and an unsubscribe function the caller must defer.
func (b *Broker) Subscribe(runID string) ([]LogEvent, <-chan LogEvent, func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	rs, ok := b.runs[runID]
	if !ok {
		return nil, nil, nil, ErrRunNotFound
	}

	history := slices.Clone(rs.logs)
	ch := make(chan LogEvent, subscriberBufSize)
	rs.subs[ch] = struct{}{}

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			b.mu.Lock()
			delete(rs.subs, ch)
			close(ch)
			b.mu.Unlock()
		})
	}
	return history, ch, unsub, nil
}

// Stats returns a point-in-time snapshot of broker counters.
func (b *Broker) Stats() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()

	st := Stats{
		RunsTotal:      b.runsTotal,
		JobsSucceeded:  b.jobsSucceeded,
		JobsFailed:     b.jobsFailed,
		LeasesRequeued: b.leasesRequeued,
		WorkersSeen:    len(b.workers),
		LogEventsTotal: b.logEventsTotal,
	}
	for _, rs := range b.runs {
		if rs.run.Status == RunPending || rs.run.Status == RunRunning {
			st.RunsActive++
		}
	}
	for _, ref := range b.jobs {
		switch ref.job.Status {
		case JobQueued:
			st.JobsQueued++
		case JobLeased:
			st.JobsLeased++
		}
	}
	return st
}

// WorkNotify returns a channel that is closed the next time a job is enqueued.
// Callers must fetch WorkNotify() before calling Claim to avoid missed wakeups.
func (b *Broker) WorkNotify() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.workCh
}

// CancelSignal returns a channel closed when the run owning jobID is cancelled.
func (b *Broker) CancelSignal(jobID string) (<-chan struct{}, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ref, ok := b.jobs[jobID]
	if !ok {
		return nil, false
	}
	return ref.rs.cancelCh, true
}

func (b *Broker) notifyWorkLocked() {
	close(b.workCh)
	b.workCh = make(chan struct{})
}

func (b *Broker) advanceLocked(rs *runState, finishedStepID string, succeeded bool, now time.Time) {
	var skip func(stepID string, reason string)
	skip = func(stepID string, reason string) {
		j := rs.run.Jobs[stepID]
		if j.Status.isTerminal() {
			return
		}
		j.Status = JobSkipped
		j.FinishedAt = now
		j.Error = reason
		b.persistJobLocked(j)
		b.emitLocked(rs, j.ID, j.StepID, "system", "SKIPPED ("+reason+")")
		for _, child := range rs.dependents[stepID] {
			rs.upstreamFailed[child] = true
			rs.remainingDeps[child]--
			if rs.remainingDeps[child] == 0 {
				skip(child, "upstream step failed")
			}
		}
	}

	for _, child := range rs.dependents[finishedStepID] {
		if !succeeded {
			rs.upstreamFailed[child] = true
		}
		rs.remainingDeps[child]--
		if rs.remainingDeps[child] != 0 {
			continue
		}
		childJob := rs.run.Jobs[child]
		if childJob.Status.isTerminal() {
			continue
		}
		if rs.cancelRequested {
			skip(child, "run cancelled")
		} else if rs.upstreamFailed[child] {
			skip(child, "upstream step failed")
		} else {
			childJob.Status = JobQueued
			b.persistJobLocked(childJob)
			b.queue = append(b.queue, childJob.ID)
			b.notifyWorkLocked()
		}
	}

	b.maybeFinishRunLocked(rs, now)
}

func (b *Broker) maybeFinishRunLocked(rs *runState, now time.Time) {
	allDone := true
	anyFailed := false
	for _, j := range rs.run.Jobs {
		if !j.Status.isTerminal() {
			allDone = false
			break
		}
		if j.Status == JobFailed || j.Status == JobTimedOut {
			anyFailed = true
		}
	}
	if !allDone {
		return
	}

	rs.run.FinishedAt = now
	switch {
	case rs.cancelRequested:
		rs.run.Status = RunCancelled
	case anyFailed:
		rs.run.Status = RunFailed
	default:
		rs.run.Status = RunSucceeded
	}
	b.persistRunStatusLocked(rs.run)
	b.emitLocked(rs, "", "", "system", fmt.Sprintf("run finished with status=%s", rs.run.Status))
}

func (b *Broker) persistJobLocked(j *Job) {
	if b.store != nil {
		_ = b.store.SaveJob(context.Background(), j)
	}
}

func (b *Broker) persistRunStatusLocked(r *Run) {
	if b.store != nil {
		_ = b.store.UpdateRunStatus(context.Background(), r.ID, r.Status, r.FinishedAt)
	}
}

func (b *Broker) emitLocked(rs *runState, jobID, stepID, stream, line string) {
	rs.nextSeq++
	ev := LogEvent{
		Seq:       rs.nextSeq,
		RunID:     rs.run.ID,
		JobID:     jobID,
		StepID:    stepID,
		Stream:    stream,
		Line:      line,
		Timestamp: time.Now().UTC(),
	}
	rs.logs = append(rs.logs, ev)
	b.logEventsTotal++
	if b.store != nil {
		_ = b.store.AppendLog(context.Background(), ev)
	}

	for ch := range rs.subs {
		select {
		case ch <- ev:
		default:
			// Drop for slow subscribers rather than stalling the broker.
		}
	}
}

func cloneRun(r *Run) *Run {
	cp := *r
	cp.Order = slices.Clone(r.Order)
	cp.Jobs = make(map[string]*Job, len(r.Jobs))
	for k, j := range r.Jobs {
		cp.Jobs[k] = cloneJob(j)
	}
	return &cp
}

func cloneJob(j *Job) *Job {
	cp := *j
	cp.Needs = slices.Clone(j.Needs)
	cp.Inputs = slices.Clone(j.Inputs)
	cp.Outputs = slices.Clone(j.Outputs)
	cp.Env = maps.Clone(j.Env)
	return &cp
}

func randomID(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
