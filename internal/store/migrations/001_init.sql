CREATE TABLE IF NOT EXISTS runs (
    id              TEXT PRIMARY KEY,
    pipeline_name   TEXT NOT NULL,
    status          TEXT NOT NULL,
    step_order      JSONB NOT NULL,
    dependents      JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL,
    finished_at     TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS jobs (
    id              TEXT PRIMARY KEY,
    run_id          TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    step_id         TEXT NOT NULL,
    command         TEXT NOT NULL,
    dir             TEXT NOT NULL DEFAULT '',
    env             JSONB NOT NULL DEFAULT '{}'::jsonb,
    timeout_ns      BIGINT NOT NULL DEFAULT 0,
    needs           JSONB NOT NULL DEFAULT '[]'::jsonb,
    attempt         INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL DEFAULT 2,
    status          TEXT NOT NULL,
    worker_id       TEXT NOT NULL DEFAULT '',
    lease_id        TEXT NOT NULL DEFAULT '',
    lease_until     TIMESTAMPTZ,
    exit_code       INT NOT NULL DEFAULT 0,
    error           TEXT NOT NULL DEFAULT '',
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_jobs_run_id ON jobs(run_id);
CREATE INDEX IF NOT EXISTS idx_jobs_status_lease ON jobs(status, lease_until);

CREATE TABLE IF NOT EXISTS log_events (
    run_id          TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    seq             BIGINT NOT NULL,
    job_id          TEXT NOT NULL DEFAULT '',
    step_id         TEXT NOT NULL DEFAULT '',
    stream          TEXT NOT NULL,
    line            TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (run_id, seq)
);
