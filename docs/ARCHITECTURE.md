# lucid — Architecture & Design Trade-offs

This document captures the key engineering decisions behind `lucid` and the failure modes it is designed to handle.

## System Topology

```mermaid
flowchart LR
    UI["Echo v4 Dashboard<br/>(//go:embed + SSE Proxy)"] <-->|HTTP / SSE| API
    GH["GitHub Webhook<br/>(HMAC-SHA256)"] --> API["Gin Coordinator API<br/>(REST, SSE, Prometheus, OTel)"]
    API --> BROKER["Broker State Machine<br/>(DAG Queue, Leases, Reaper, Pub/Sub)"]
    BROKER <--> PG["PostgreSQL (pgx/v5)<br/>(Runs, Jobs, Logs, Recovery)"]
    GRPC["gRPC WorkerService<br/>(Bidirectional Streams)"] <--> BROKER
    GRPC <--> ART["Artifact Store<br/>(Content-Addressable Blobs)"]
    WORKER["lucid agent<br/>(Host or Docker Container)"] <-->|gRPC + HTTP2| GRPC
```

## Key Design Decisions

### 1. Leases + Fencing Tokens vs. TCP Disconnect Detection
- **Why not rely on TCP disconnects alone?** A worker experiencing a GC pause, kernel freeze, or half-open network partition looks connected even though it stopped making progress.
- **How `lucid` handles it:** Every claimed job receives a unique `lease_id` and `lease_until` deadline (`LeaseTTL`). Workers renew the lease with periodic heartbeats. If a lease expires, the reaper re-queues the job (up to `max_attempts`) and issues a **brand-new `lease_id`**.
- **Fencing against zombie workers:** `Heartbeat`, `AppendLog`, and `Complete` all require the caller's `lease_id` to match the broker's active lease. If a stalled Worker 1 wakes up later and tries to report completion, the broker rejects it with `ErrLeaseMismatch` / HTTP `409 Conflict`.
- **Delivery guarantee:** **At-least-once execution** (verified by `TestChaosWorkerCrashAndLeaseRecovery`). Pipeline steps should be idempotent.

### 2. Bidirectional gRPC Streams for Workers, Gin REST/SSE for Users
- **Why split protocols?**
  - Workers benefit from persistent HTTP/2 bidirectional streams (`proto/lucid/v1/worker.proto`): instant job push (no 250ms polling wasted), multiplexed log chunks, immediate cancel push, and chunked artifact transfers.
  - Browsers, `curl`, and GitHub webhooks speak HTTP/1.1 cleanly, so the user-facing control plane stays on Gin REST + SSE, proxied by the embedded Echo v4 dashboard (`//go:embed`).

### 3. Optional PostgreSQL Durability (`broker.Persistence`)
- **Trade-off:** Defining a small `Persistence` interface in `internal/broker/persist.go` lets the broker run **zero-setup in memory** for tests and local demos, or persist runs, jobs, leases, and log sequences transactionally to PostgreSQL (`pgx/v5`) via `--dsn`.
- **Crash recovery:** On startup, `Broker.Recover(ctx)` replays persisted runs/jobs/logs and rebuilds `remainingDeps`, `upstreamFailed`, and the FIFO dispatch queue.

### 4. Process-Group Cleanup & Container Isolation
- Host steps run with `Setpgid: true` and negative-PID `SIGKILL` (`syscall.Kill(-pid, SIGKILL)`) so cancelling a shell step kills all child processes instead of leaving orphans holding stdout/stderr pipes open.
- Steps with `image:` execute inside isolated Docker containers (`internal/container/docker.go`) with optional CPU/memory limits.

### 5. Non-Blocking Log Fan-Out
- Each SSE subscriber receives a snapshot of historical log events plus a buffered live channel (`256` events). Broker broadcasts use a non-blocking `select { case ch <- ev: default: }` so one slow browser tab can never stall job execution or other subscribers.

### 6. Observability (`internal/observability`)
- **Prometheus (`client_golang`):** Custom isolated `prometheus.Registry` exposing Go runtime metrics, `lucid_http_request_duration_seconds` histograms, and live broker counters/gauges scraped directly from `broker.Stats()` (no drift or duplicate state).
- **OpenTelemetry:** W3C `TraceContext` propagation and spans wired through the Gin coordinator middleware. Ready to export to Jaeger/Tempo/Grafana by attaching an OTLP batcher.
