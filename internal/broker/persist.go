package broker

import (
	"context"
	"time"
)

// PersistedRun holds the full durable state required to reconstruct a Run
// and its DAG scheduling metadata after a coordinator restart.
type PersistedRun struct {
	Run        *Run
	Dependents map[string][]string
	Logs       []LogEvent
}

// Persistence is the optional durable storage backend plugged into Broker.
// When nil, Broker runs purely in memory.
type Persistence interface {
	SaveRun(ctx context.Context, run *Run, dependents map[string][]string) error
	UpdateRunStatus(ctx context.Context, runID string, status RunStatus, finishedAt time.Time) error
	SaveJob(ctx context.Context, job *Job) error
	AppendLog(ctx context.Context, ev LogEvent) error
	LoadRuns(ctx context.Context) ([]PersistedRun, error)
}
