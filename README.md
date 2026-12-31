# lucid

**`lucid`** is a local and distributed **DAG CI/CD pipeline runner** built in Go. Define a YAML pipeline with dependencies, timeouts, Docker images, inputs, and outputs — run it locally with SHA-256 content-addressable caching, or deploy a full distributed stack with a **Gin** coordinator API, **PostgreSQL** durability, bidirectional **gRPC** worker streaming, remote artifact storage, **Prometheus** + **OpenTelemetry** observability, and a single-binary **Echo v4** live web dashboard.

![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)
![Version](https://img.shields.io/badge/version-v1.3.0-22c55e)
![CI](https://img.shields.io/github/actions/workflow/status/iabasraza/lucid/ci.yml?branch=main)

---

## Architecture

```mermaid
flowchart LR
    UI["Echo v4 Dashboard<br/>(//go:embed + SSE Proxy)"] <-->|HTTP / SSE| API
    GH["GitHub Webhook<br/>(HMAC-SHA256)"] --> API["Gin Coordinator API<br/>(REST, SSE, Prometheus, OTel)"]
    API --> BROKER["internal/broker<br/>(DAG Queue, Leases, Reaper, Pub/Sub)"]
    BROKER <--> PG["PostgreSQL (pgx/v5)<br/>(Runs, Jobs, Logs, Recovery)"]
    GRPC["gRPC WorkerService<br/>(Bidirectional Streams)"] <--> BROKER
    GRPC <--> ART["Artifact Store<br/>(SHA-256 Blobs)"]
    WORKER["lucid agent<br/>(Host or Docker Container)"] <-->|gRPC + HTTP/2| GRPC

    CLI["lucid plan / run / cache<br/>(Cobra CLI)"] --> DAG["internal/dag<br/>(YAML Parser, Cycle Detection)"]
    DAG --> RUN["internal/runner<br/>(Concurrent Scheduler, pgid Kill)"]
    RUN --> CACHE["internal/cache<br/>(Local SHA-256 Cache)"]
```

See [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md) for deep dives on **leases & fencing tokens**, **at-least-once recovery**, **gRPC vs. REST/SSE**, **PostgreSQL crash recovery**, and **non-blocking log fan-out**.

---

## Highlights

- **Dependency-Driven DAG Engine (`internal/dag`, `internal/runner`):** Strict YAML parsing (`KnownFields`), cycle detection, Kahn's topological sort, parallel execution with early start (no wave barriers), downstream skipping on failure, `-fail-fast`, and `Setpgid` process-group kills on timeout/cancel.
- **Content-Addressable SHA-256 Cache (`internal/cache`):** Hashes commands, env, upstream keys, and input files; deduplicates blobs under `.lucid/cache/`; restores outputs atomically with executable permissions preserved.
- **Distributed Coordinator & Fencing Leases (`internal/broker`):** FIFO job queue, unique `lease_id` fencing tokens, heartbeat renewal, automatic lease-expiry re-queueing on worker crashes, cancellation propagation, and non-blocking log pub/sub.
- **Bidirectional gRPC Streaming (`proto/lucid/v1`, `internal/grpcserver`, `internal/worker`):** Persistent HTTP/2 streams for instant job push, batched live log chunks, heartbeats, immediate cancellation push, and chunked remote artifact upload/download.
- **Docker Container Steps (`internal/container`):** Optional `image:`, `cpus:`, and `memory:` fields in `lucid.yaml` run steps inside isolated Docker containers with mounted workspaces.
- **PostgreSQL Durability (`internal/store`):** Optional `pgx/v5` + `database/sql` backend with embedded SQL migrations (`//go:embed`) and full state recovery on coordinator restart (`Broker.Recover`).
- **Control Plane & Web Dashboard (`internal/api`, `internal/web`):**
  - **Gin** REST API (`/runs`, `/runs/{id}/cancel`), live SSE log streaming (`/runs/{id}/logs`), and constant-time HMAC-SHA256 GitHub webhook trigger (`/webhooks/github`).
  - **Echo v4** single-binary live DAG dashboard (`//go:embed`) with SSE proxy (`FlushInterval: -1`).
- **Observability (`internal/observability`):** Official **Prometheus** `client_golang` `/metrics` registry (live broker counters/gauges, HTTP latency histograms, Go runtime metrics), **OpenTelemetry** W3C `TraceContext` tracing, structured `slog` logs, and localhost `pprof`.
- **Chaos Recovery Verified:** `TestChaosWorkerCrashAndLeaseRecovery` simulates a worker dying mid-flight over gRPC, verifies lease expiry and fencing token rotation, and confirms a healthy worker finishes attempt 2.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| CLI | `github.com/spf13/cobra` |
| Coordinator API | `github.com/gin-gonic/gin` |
| Web Dashboard | `github.com/labstack/echo/v4` + `//go:embed` |
| Worker Transport | `google.golang.org/grpc` + Protocol Buffers (`lucid.v1`) |
| Persistence | PostgreSQL (`github.com/jackc/pgx/v5` + `database/sql`) |
| Container Runtime | Docker (`image:`, `cpus:`, `memory:`) |
| Observability | Prometheus `client_golang`, OpenTelemetry SDK, `log/slog`, `pprof` |
| Pipeline Config | `gopkg.in/yaml.v3` |

---

## Quick Start

### 1. Local DAG Execution + SHA-256 Cache

```bash
go run ./cmd/lucid plan -f lucid.yaml
go run ./cmd/lucid run -f lucid.yaml -j 4
go run ./cmd/lucid run -f lucid.yaml          # warm cache: restores outputs in milliseconds
go run ./cmd/lucid cache ls
go run ./cmd/lucid version
```

### 2. Full Distributed Stack (Postgres + Gin + gRPC + Worker + Echo UI)

Start PostgreSQL (optional — omit `DATABASE_URL` to run in memory):
```bash
docker compose up -d postgres
```

Terminal 1 — **Coordinator** (Gin HTTP `:8090`, gRPC `:9090`, `pprof` `:6061`):
```bash
DATABASE_URL="postgres://lucid:lucid@127.0.0.1:5432/lucid?sslmode=disable" \
LUCID_WEBHOOK_SECRET=dev-secret \
go run ./cmd/lucid server \
  --addr 127.0.0.1:8090 \
  --grpc-addr 127.0.0.1:9090 \
  --pipeline lucid.yaml
```

Terminal 2 — **Worker agent** (connects over bidirectional gRPC):
```bash
go run ./cmd/lucid agent --grpc 127.0.0.1:9090 --id worker-1 --dir .
```

Terminal 3 — **Echo live Web Dashboard** (`http://127.0.0.1:3000`):
```bash
go run ./cmd/lucid ui --addr 127.0.0.1:3000 --api http://127.0.0.1:8090
```

Open **`http://127.0.0.1:3000`** to submit pipelines, inspect live DAG step statuses, cancel runs, and stream real-time SSE logs.

---

## Project Layout

```text
cmd/
  lucid/                 Cobra CLI: plan, run, cache, server, agent, ui, version
docs/
  ARCHITECTURE.md        Design decisions, fencing tokens, failure modes, trade-offs
internal/
  api/                   Gin REST API, HMAC-SHA256 webhooks, SSE logs, OTel/Prometheus middleware
  artifacts/             Remote SHA-256 artifact store shared across workers
  broker/                DAG queue, leases, fencing tokens, reaper, persistence hook, log pub/sub
  cache/                 Local SHA-256 content-addressable cache & atomic restore
  container/             Docker step executor with CPU/memory limits
  dag/                   Strict YAML loader, validation, cycle detection, Kahn's topo sort
  grpcserver/            Bidirectional gRPC WorkerService + chaos crash recovery test
  observability/         Prometheus client_golang registry & OpenTelemetry TracerProvider
  proto/lucidv1/         Generated protobuf & gRPC Go stubs
  runner/                Local dependency-driven concurrent executor & prefixed log writer
  store/                 PostgreSQL persistence (pgx/v5) + embedded SQL migrations
  web/                   Echo v4 embedded single-binary DAG dashboard + SSE proxy
  worker/                Streaming gRPC worker agent with heartbeats & log chunking
proto/lucid/v1/
  worker.proto           gRPC WorkerService definition
docker-compose.yml       Local PostgreSQL 16 service
Makefile                 proto, vet, test, build, run-self, pg-up, pg-down
lucid.yaml               Self-check pipeline (vet + test -race -> build -> smoke)
```

---

## Development & Verification

```bash
make proto   # regenerate protobuf/gRPC stubs
make vet     # run go vet ./...
make test    # run go test -race -v ./...
make build   # build ./lucid binary
```

---

## Release History

- **`v1.3.0`** — Official Prometheus `client_golang` metrics, OpenTelemetry tracing, gRPC chaos crash-recovery test, `docs/ARCHITECTURE.md`, and README rewrite.
- **`v1.2.0`** — Bidirectional gRPC worker streaming, Docker container step isolation (`image:`, `cpus:`, `memory:`), and remote artifact upload/download.
- **`v1.1.0`** — PostgreSQL durability (`pgx/v5`), Gin coordinator API, Echo v4 embedded dashboard, Cobra CLI, `Makefile`, and GitHub Actions CI.
- **`v1.0.0-m4`** — Coordinator HTTP API, HMAC-SHA256 webhooks, live SSE log streaming, `/healthz`, `/metrics`, and `pprof`.
- **`v0.3.0-m3`** — Distributed broker, leased job queue, heartbeats, crash re-queuing, and polling worker agent.
- **`v0.2.0-m2`** — Local SHA-256 content-addressable artifact cache and `lucid cache ls|clean`.
- **`v0.1.0-m1`** — Local DAG YAML parser, cycle detection, concurrent runner, and CLI.
