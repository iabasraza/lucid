// Package store provides Postgres-backed durable persistence for the lucid broker.
package store

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/iabasraza/lucid/internal/broker"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// PostgresStore implements broker.Persistence backed by PostgreSQL via pgx/v5.
type PostgresStore struct {
	db *sql.DB
}

// OpenPostgres connects to PostgreSQL, tunes the connection pool, verifies
// connectivity, and applies embedded SQL migrations idempotently.
func OpenPostgres(ctx context.Context, dsn string) (*PostgresStore, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	s := &PostgresStore{db: db}
	if err := s.Migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the underlying connection pool.
func (s *PostgresStore) Close() error {
	return s.db.Close()
}

// Migrate executes all embedded SQL schema migrations in lexicographical order.
func (s *PostgresStore) Migrate(ctx context.Context) error {
	entries, err := migrationsFS.ReadDir("migrations")
	if err != nil {
		return fmt.Errorf("read migrations dir: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	slices.Sort(names)
	for _, name := range names {
		sqlBytes, err := migrationsFS.ReadFile("migrations/" + name)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}
		if _, err := s.db.ExecContext(ctx, string(sqlBytes)); err != nil {
			return fmt.Errorf("apply migration %s: %w", name, err)
		}
	}
	return nil
}

// SaveRun persists a newly submitted Run and all of its Jobs in a single transaction.
func (s *PostgresStore) SaveRun(ctx context.Context, run *broker.Run, dependents map[string][]string) error {
	orderJSON, err := json.Marshal(run.Order)
	if err != nil {
		return err
	}
	depsJSON, err := json.Marshal(dependents)
	if err != nil {
		return err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `
		INSERT INTO runs (id, pipeline_name, status, step_order, dependents, created_at, finished_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, run.ID, run.PipelineName, string(run.Status), orderJSON, depsJSON, run.CreatedAt, nullTime(run.FinishedAt))
	if err != nil {
		return fmt.Errorf("insert run: %w", err)
	}

	for _, stepID := range run.Order {
		job := run.Jobs[stepID]
		if err := upsertJob(ctx, tx, job); err != nil {
			return err
		}
	}

	return tx.Commit()
}

// UpdateRunStatus updates a run's status and completion timestamp.
func (s *PostgresStore) UpdateRunStatus(ctx context.Context, runID string, status broker.RunStatus, finishedAt time.Time) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE runs SET status = $2, finished_at = $3 WHERE id = $1
	`, runID, string(status), nullTime(finishedAt))
	return err
}

// SaveJob upserts the latest state of a job.
func (s *PostgresStore) SaveJob(ctx context.Context, job *broker.Job) error {
	return upsertJob(ctx, s.db, job)
}

// AppendLog inserts a single log event row.
func (s *PostgresStore) AppendLog(ctx context.Context, ev broker.LogEvent) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO log_events (run_id, seq, job_id, step_id, stream, line, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (run_id, seq) DO NOTHING
	`, ev.RunID, ev.Seq, ev.JobID, ev.StepID, ev.Stream, ev.Line, ev.Timestamp)
	return err
}

// LoadRuns loads all persisted runs, jobs, and log history oldest-first so the
// broker can reconstruct in-memory state cleanly on restart.
func (s *PostgresStore) LoadRuns(ctx context.Context) ([]broker.PersistedRun, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, pipeline_name, status, step_order, dependents, created_at, finished_at
		FROM runs
		ORDER BY created_at ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("query runs: %w", err)
	}
	defer rows.Close()

	var out []broker.PersistedRun
	for rows.Next() {
		var (
			id, name, status       string
			orderJSON, depsJSON    []byte
			createdAt              time.Time
			finishedAt             sql.NullTime
		)
		if err := rows.Scan(&id, &name, &status, &orderJSON, &depsJSON, &createdAt, &finishedAt); err != nil {
			return nil, err
		}
		var order []string
		if err := json.Unmarshal(orderJSON, &order); err != nil {
			return nil, err
		}
		deps := make(map[string][]string)
		if err := json.Unmarshal(depsJSON, &deps); err != nil {
			return nil, err
		}
		run := &broker.Run{
			ID:           id,
			PipelineName: name,
			Status:       broker.RunStatus(status),
			CreatedAt:    createdAt.UTC(),
			Order:        order,
			Jobs:         make(map[string]*broker.Job, len(order)),
		}
		if finishedAt.Valid {
			run.FinishedAt = finishedAt.Time.UTC()
		}
		out = append(out, broker.PersistedRun{Run: run, Dependents: deps})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for i := range out {
		runID := out[i].Run.ID
		if err := s.loadJobs(ctx, runID, out[i].Run.Jobs); err != nil {
			return nil, err
		}
		logs, err := s.loadLogs(ctx, runID)
		if err != nil {
			return nil, err
		}
		out[i].Logs = logs
	}
	return out, nil
}

func (s *PostgresStore) loadJobs(ctx context.Context, runID string, dst map[string]*broker.Job) error {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, run_id, step_id, command, dir, image, cpus, memory, inputs, outputs,
		       env, timeout_ns, needs, attempt, max_attempts, status, worker_id, lease_id,
		       lease_until, exit_code, error, started_at, finished_at
		FROM jobs
		WHERE run_id = $1
	`, runID)
	if err != nil {
		return fmt.Errorf("query jobs: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			j                                   broker.Job
			inputsJSON, outputsJSON             []byte
			envJSON, needsJSON                  []byte
			timeoutNS                           int64
			status                              string
			leaseUntil, startT, finT            sql.NullTime
		)
		if err := rows.Scan(
			&j.ID, &j.RunID, &j.StepID, &j.Command, &j.Dir,
			&j.Image, &j.CPUs, &j.Memory, &inputsJSON, &outputsJSON,
			&envJSON, &timeoutNS, &needsJSON, &j.Attempt, &j.MaxAttempts,
			&status, &j.WorkerID, &j.LeaseID, &leaseUntil,
			&j.ExitCode, &j.Error, &startT, &finT,
		); err != nil {
			return err
		}
		j.Timeout = time.Duration(timeoutNS)
		j.Status = broker.JobStatus(status)
		_ = json.Unmarshal(inputsJSON, &j.Inputs)
		_ = json.Unmarshal(outputsJSON, &j.Outputs)
		_ = json.Unmarshal(envJSON, &j.Env)
		_ = json.Unmarshal(needsJSON, &j.Needs)
		if leaseUntil.Valid {
			j.LeaseUntil = leaseUntil.Time.UTC()
		}
		if startT.Valid {
			j.StartedAt = startT.Time.UTC()
		}
		if finT.Valid {
			j.FinishedAt = finT.Time.UTC()
		}
		cp := j
		dst[j.StepID] = &cp
	}
	return rows.Err()
}

func (s *PostgresStore) loadLogs(ctx context.Context, runID string) ([]broker.LogEvent, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT run_id, seq, job_id, step_id, stream, line, created_at
		FROM log_events
		WHERE run_id = $1
		ORDER BY seq ASC
	`, runID)
	if err != nil {
		return nil, fmt.Errorf("query logs: %w", err)
	}
	defer rows.Close()

	var logs []broker.LogEvent
	for rows.Next() {
		var ev broker.LogEvent
		if err := rows.Scan(&ev.RunID, &ev.Seq, &ev.JobID, &ev.StepID, &ev.Stream, &ev.Line, &ev.Timestamp); err != nil {
			return nil, err
		}
		ev.Timestamp = ev.Timestamp.UTC()
		logs = append(logs, ev)
	}
	return logs, rows.Err()
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func upsertJob(ctx context.Context, db execer, j *broker.Job) error {
	inputsJSON, err := json.Marshal(j.Inputs)
	if err != nil {
		return err
	}
	outputsJSON, err := json.Marshal(j.Outputs)
	if err != nil {
		return err
	}
	envJSON, err := json.Marshal(j.Env)
	if err != nil {
		return err
	}
	needsJSON, err := json.Marshal(j.Needs)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `
		INSERT INTO jobs (
			id, run_id, step_id, command, dir, image, cpus, memory, inputs, outputs,
			env, timeout_ns, needs, attempt, max_attempts, status, worker_id, lease_id,
			lease_until, exit_code, error, started_at, finished_at
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
			$11, $12, $13, $14, $15, $16, $17, $18,
			$19, $20, $21, $22, $23
		)
		ON CONFLICT (id) DO UPDATE SET
			attempt = EXCLUDED.attempt,
			status = EXCLUDED.status,
			worker_id = EXCLUDED.worker_id,
			lease_id = EXCLUDED.lease_id,
			lease_until = EXCLUDED.lease_until,
			exit_code = EXCLUDED.exit_code,
			error = EXCLUDED.error,
			started_at = EXCLUDED.started_at,
			finished_at = EXCLUDED.finished_at
	`,
		j.ID, j.RunID, j.StepID, j.Command, j.Dir,
		j.Image, j.CPUs, j.Memory, inputsJSON, outputsJSON,
		envJSON, int64(j.Timeout), needsJSON, j.Attempt, j.MaxAttempts,
		string(j.Status), j.WorkerID, j.LeaseID, nullTime(j.LeaseUntil),
		j.ExitCode, j.Error, nullTime(j.StartedAt), nullTime(j.FinishedAt),
	)
	return err
}

func nullTime(t time.Time) sql.NullTime {
	if t.IsZero() {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: t.UTC(), Valid: true}
}
