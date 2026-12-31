// Package broker implements a distributed CI/CD coordinator managing pipeline
// runs, job queues, worker leases, heartbeats, crash re-queuing, and log fan-out.
package broker

import "time"

// RunStatus represents the overall lifecycle state of a pipeline run.
type RunStatus string

const (
	RunPending   RunStatus = "pending"
	RunRunning   RunStatus = "running"
	RunSucceeded RunStatus = "succeeded"
	RunFailed    RunStatus = "failed"
	RunCancelled RunStatus = "cancelled"
)

// JobStatus represents the lifecycle state of a single step job.
type JobStatus string

const (
	JobWaiting   JobStatus = "waiting"
	JobQueued    JobStatus = "queued"
	JobLeased    JobStatus = "leased"
	JobSucceeded JobStatus = "succeeded"
	JobFailed    JobStatus = "failed"
	JobTimedOut  JobStatus = "timed_out"
	JobCancelled JobStatus = "cancelled"
	JobSkipped   JobStatus = "skipped"
)

func (s JobStatus) isTerminal() bool {
	switch s {
	case JobSucceeded, JobFailed, JobTimedOut, JobCancelled, JobSkipped:
		return true
	default:
		return false
	}
}

// Job is a single schedulable unit of work belonging to a Run.
type Job struct {
	ID          string            `json:"id"`
	RunID       string            `json:"run_id"`
	StepID      string            `json:"step_id"`
	Command     string            `json:"command"`
	Dir         string            `json:"dir,omitempty"`
	Image       string            `json:"image,omitempty"`
	CPUs        string            `json:"cpus,omitempty"`
	Memory      string            `json:"memory,omitempty"`
	Inputs      []string          `json:"inputs,omitempty"`
	Outputs     []string          `json:"outputs,omitempty"`
	Env         map[string]string `json:"env,omitempty"`
	Timeout     time.Duration     `json:"timeout,omitempty"`
	Needs       []string          `json:"needs,omitempty"`
	Attempt     int               `json:"attempt"`
	MaxAttempts int               `json:"max_attempts"`
	Status      JobStatus         `json:"status"`
	WorkerID    string            `json:"worker_id,omitempty"`
	LeaseID     string            `json:"lease_id,omitempty"`
	LeaseUntil  time.Time         `json:"lease_until,omitzero"`
	ExitCode    int               `json:"exit_code"`
	Error       string            `json:"error,omitempty"`
	StartedAt   time.Time         `json:"started_at,omitzero"`
	FinishedAt  time.Time         `json:"finished_at,omitzero"`
}

// Run tracks the state and jobs of one submitted pipeline execution.
type Run struct {
	ID           string          `json:"id"`
	PipelineName string          `json:"pipeline_name"`
	Status       RunStatus       `json:"status"`
	CreatedAt    time.Time       `json:"created_at"`
	FinishedAt   time.Time       `json:"finished_at,omitzero"`
	Order        []string        `json:"order"` // step IDs in topological order
	Jobs         map[string]*Job `json:"jobs"`  // keyed by step ID
}

// LogEvent is a single streamed log line produced during a Run.
type LogEvent struct {
	Seq       int64     `json:"seq"`
	RunID     string    `json:"run_id"`
	JobID     string    `json:"job_id"`
	StepID    string    `json:"step_id"`
	Stream    string    `json:"stream"` // stdout, stderr, or system
	Line      string    `json:"line"`
	Timestamp time.Time `json:"timestamp"`
}

// ClaimRequest is sent by a worker polling for the next available job.
type ClaimRequest struct {
	WorkerID string `json:"worker_id"`
}

// HeartbeatRequest extends an active job lease.
type HeartbeatRequest struct {
	WorkerID string `json:"worker_id"`
	LeaseID  string `json:"lease_id"`
}

// HeartbeatResponse reports lease extension and whether the worker must cancel.
type HeartbeatResponse struct {
	OK        bool `json:"ok"`
	Cancelled bool `json:"cancelled"`
}

// AppendLogRequest appends a single log line for a leased job.
type AppendLogRequest struct {
	LeaseID string `json:"lease_id"`
	Stream  string `json:"stream"`
	Line    string `json:"line"`
}

// CompleteRequest reports the final outcome of a leased job.
type CompleteRequest struct {
	LeaseID  string    `json:"lease_id"`
	Status   JobStatus `json:"status"`
	ExitCode int       `json:"exit_code"`
	Error    string    `json:"error,omitempty"`
}

// Stats captures coordinator counters for observability (/metrics & /healthz).
type Stats struct {
	RunsTotal       uint64 `json:"runs_total"`
	RunsActive      int    `json:"runs_active"`
	JobsQueued      int    `json:"jobs_queued"`
	JobsLeased      int    `json:"jobs_leased"`
	JobsSucceeded   uint64 `json:"jobs_succeeded"`
	JobsFailed      uint64 `json:"jobs_failed"`
	LeasesRequeued  uint64 `json:"leases_requeued"`
	WorkersSeen     int    `json:"workers_seen"`
	LogEventsTotal  uint64 `json:"log_events_total"`
}
