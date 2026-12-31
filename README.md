# lucid

A local and distributed **DAG CI/CD pipeline runner** built in Go. Define a YAML pipeline with dependencies, timeouts, inputs, and outputs — run it locally with SHA-256 content-addressable caching, or run a **Gin** coordinator backed by **PostgreSQL**, remote worker agents, GitHub HMAC-SHA256 webhooks, and a live **Echo** Web UI dashboard streaming Server-Sent Events (SSE) logs.

---

## Architecture

```mermaid
flowchart LR
    UI["lucid ui — Echo v4<br/>(//go:embed DAG Dashboard + SSE Proxy)"] <-->|HTTP / SSE| API
    GH["GitHub Webhook<br/>(HMAC-SHA256)"] --> API["lucid server — Gin<br/>(REST, SSE Logs, /healthz, /metrics)"]
    API --> BROKER["internal/broker<br/>(Job Queue, Leases, Heartbeats, Re-queue, Pub/Sub)"]
    BROKER <--> PG["PostgreSQL (pgx/v5)<br/>(Runs, Jobs, Logs, Crash Recovery)"]
    WORKER["lucid agent<br/>(Claim, Heartbeat, Stream Logs, Complete)"] <-->|HTTP| API

    CLI["lucid plan / run / cache<br/>(Cobra CLI)"] --> DAG["internal/dag<br/>(YAML Parser, Cycle Detection, Topo Sort)"]
    DAG --> RUN["internal/runner<br/>(Concurrent Scheduler, Process Groups)"]
    RUN --> CACHE["internal/cache<br/>(SHA-256 Blobs & Manifests)"]
```

### Tech Stack & Project Layout

- **CLI:** `github.com/spf13/cobra`
- **Coordinator API:** `github.com/gin-gonic/gin`
- **Web Dashboard:** `github.com/labstack/echo/v4` + `//go:embed` single-binary UI
- **Persistence:** PostgreSQL via `github.com/jackc/pgx/v5` + `database/sql` + embedded migrations
- **Config:** `gopkg.in/yaml.v3`

```text
cmd/
  lucid/            Cobra CLI: plan, run, cache, server, agent, ui
internal/
  dag/              Strict YAML loader, validation, cycle detection, Kahn's topological sort
  runner/           Dependency-driven concurrent local executor, prefixed log writer, pgid kill
  cache/            Content-addressable SHA-256 blob store + atomic restore & invalidation
  broker/           Distributed run/job state machine, leases, reaper, log pub/sub, persistence hook
  store/            PostgreSQL persistence (pgx/v5) + embedded SQL migrations
  worker/           Polling agent executing leased jobs with heartbeats and streamed logs
  api/              Gin coordinator HTTP API, HMAC-SHA256 GitHub webhook, live SSE logs, /metrics
  web/              Echo v4 embedded live DAG dashboard + SSE reverse proxy
docker-compose.yml  Local PostgreSQL 16 service
lucid.yaml          Self-check pipeline (runs vet + test -race in parallel -> build -> smoke)
```

---

## Quick Start

### 1. Local DAG Execution + SHA-256 Cache

```bash
go run ./cmd/lucid plan -f lucid.yaml
go run ./cmd/lucid run -f lucid.yaml -j 4
go run ./cmd/lucid run -f lucid.yaml          # warm cache: restores outputs in milliseconds
go run ./cmd/lucid cache ls
```

### 2. Full Distributed Stack (PostgreSQL + Gin API + Worker Agent + Echo Dashboard)

Start PostgreSQL (optional — omit `--dsn` to run purely in memory):
```bash
docker compose up -d postgres
```

Terminal 1 — **Gin coordinator API** (`:8090`, plus `pprof` on `:6061`):
```bash
DATABASE_URL="postgres://lucid:lucid@127.0.0.1:5432/lucid?sslmode=disable" \
LUCID_WEBHOOK_SECRET=dev-secret \
go run ./cmd/lucid server --addr 127.0.0.1:8090 --pipeline lucid.yaml
```

Terminal 2 — **Worker agent**:
```bash
go run ./cmd/lucid agent --server http://127.0.0.1:8090 --id worker-1 --dir .
```

Terminal 3 — **Echo live Web Dashboard** (`http://127.0.0.1:3000`):
```bash
go run ./cmd/lucid ui --addr 127.0.0.1:3000 --api http://127.0.0.1:8090
```

Open **`http://127.0.0.1:3000`** to submit pipelines, inspect live DAG step statuses, cancel runs, and watch streaming SSE logs in real time.

---

## Testing

```bash
make vet
make test
make build
```
