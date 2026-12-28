# lucid

A local and distributed **DAG CI/CD pipeline runner** built in Go. Define a YAML pipeline with dependencies, timeouts, inputs, and outputs — run it locally with SHA-256 content-addressable caching, or run a coordinator server with remote worker agents, GitHub HMAC-SHA256 webhooks, and live Server-Sent Events (SSE) log streaming.

---

## Architecture

```mermaid
flowchart LR
    CLI["lucid plan / run / cache"] --> DAG["internal/dag<br/>(YAML Parser, Cycle Detection, Topo Sort)"]
    DAG --> RUN["internal/runner<br/>(Concurrent Scheduler, Process Groups, Prefixed Logs)"]
    RUN --> CACHE["internal/cache<br/>(SHA-256 Blobs, Manifests, Deduplication)"]

    GH["GitHub Webhook (HMAC-SHA256)"] --> API["internal/api<br/>(REST, SSE Logs, /healthz, /metrics)"]
    API --> BROKER["internal/broker<br/>(Job Queue, Leases, Heartbeats, Re-queue, Pub/Sub)"]
    WORKER["lucid agent / internal/worker<br/>(Claim, Heartbeat, Stream Logs, Complete)"] <-->|HTTP| API
```

### Project Layout

```text
cmd/
  lucid/         CLI binary: plan, run, cache, server, agent, version
internal/
  dag/           Strict YAML loader, validation, cycle detection, Kahn's topological sort
  runner/        Dependency-driven concurrent local executor, prefixed log writer, pgid kill
  cache/         Content-addressable SHA-256 blob store + atomic restore & invalidation
  broker/        Distributed run/job state machine, leases, reaper, log fan-out pub/sub
  worker/        Polling agent executing leased jobs with heartbeats and streamed logs
  api/           Coordinator HTTP API, HMAC-SHA256 GitHub webhook, live SSE logs, /metrics
lucid.yaml       Self-check pipeline (runs vet + test -race in parallel -> build -> smoke)
```

---

## Quick Start

### 1. Local DAG Execution + SHA-256 Cache

```bash
# Validate pipeline and inspect parallel stages
go run ./cmd/lucid plan -f lucid.yaml

# Run locally (cold cache)
go run ./cmd/lucid run -f lucid.yaml -j 4

# Run again (warm cache — unchanged steps restore in milliseconds)
go run ./cmd/lucid run -f lucid.yaml

# Inspect or clear cached blobs
go run ./cmd/lucid cache ls
go run ./cmd/lucid cache clean
```

### 2. Distributed Mode (Coordinator + Worker Agent)

Terminal 1 — start the coordinator API (and `pprof` on `127.0.0.1:6061`):
```bash
LUCID_WEBHOOK_SECRET=dev-secret go run ./cmd/lucid server \
  -addr 127.0.0.1:8090 \
  -pipeline lucid.yaml
```

Terminal 2 — start one or more worker agents:
```bash
go run ./cmd/lucid agent -server http://127.0.0.1:8090 -id worker-1 -dir .
```

Terminal 3 — submit a run and stream live logs over SSE:
```bash
curl -s -X POST http://127.0.0.1:8090/runs --data-binary @lucid.yaml
curl -N http://127.0.0.1:8090/runs/<run-id>/logs
curl http://127.0.0.1:8090/metrics
```

---

## Milestones

- **M1 — Local DAG Engine:** Strict YAML parsing (`KnownFields`), cycle detection, Kahn's topological sort, dependency-driven scheduler (early start without wave barriers), `Setpgid` process-group kills on timeout/cancel, mutex-guarded line-prefixed streaming logs, and CLI (`plan`, `run`).
- **M2 — Content-Addressable Cache:** SHA-256 input/command/env/upstream hashing, deduplicated blob storage under `.lucid/cache/`, atomic restore preserving executable bits, and `lucid cache ls|clean`.
- **M3 — Distributed Broker & Worker:** Coordinator managing job queues, worker leases, heartbeat renewal, crash recovery via lease-expiry re-queuing, cancellation propagation, and non-blocking log pub/sub.
- **M4 — Control API, Webhooks & SSE:** REST control endpoints (`/runs`, `/runs/{id}/cancel`), live SSE log streaming (`/runs/{id}/logs` with `http.ResponseController`), constant-time HMAC-SHA256 GitHub webhook verification (`/webhooks/github`), `/healthz`, Prometheus `/metrics`, and localhost `pprof`.

---

## Testing

```bash
go vet ./...
go build ./...
go test -race -v ./...
```
