# Project 006 — Distributed Workflow Execution Engine

Project 006 is an independently implemented Go workflow engine for coordinating dependency-aware tasks across multiple worker and scheduler processes. Its proof is the coordination mechanism: durable state transitions, PostgreSQL-backed task ownership, leases, fencing tokens, retries, idempotent completion, and replayable execution history.

It is intentionally smaller than Temporal, Restate, Dapr, Airflow, or Conductor. It is a portfolio systems project that makes the consistency boundary and failure limitations inspectable.

## What it demonstrates

- Deterministic DAG validation with duplicate, missing dependency, self-loop, cycle, and empty-graph rejection.
- Parallel ready-task scheduling with priority, deadline urgency, aging, and bounded worker concurrency.
- A versioned task state machine with durable event history and replay that never invokes handlers.
- PostgreSQL persistence with migrations, transactional claims, `FOR UPDATE SKIP LOCKED`, state versioning, and explicit lease-clock injection.
- Worker registration, capabilities, heartbeats, lease renewal, retry backoff, timeouts, cancellation, and dead-letter outcomes.
- Bearer-token authentication for the network API; set `WORKFLOW_API_TOKEN` before starting `workflowd` and its workers.
- Monotonically increasing fencing tokens. A delayed worker cannot complete a task after a new owner has claimed it.
- Stable idempotency keys for workflow submission and registered handler names. Public APIs never execute arbitrary shell commands.
- HTTP/JSON control-plane API, typed worker client, CLI, metrics endpoint, and a Docker Compose topology with two schedulers and two workers.

## Consistency and delivery semantics

PostgreSQL is the authoritative coordination service. A state mutation and its execution event commit in one transaction. Schedulers compete on rows; they do not form a separate consensus protocol. The consequence is clear: PostgreSQL availability bounds the deployment, and the default Compose setup is a local multi-container demonstration rather than a multi-region cluster.

Task delivery is at least once. A worker may run a handler again after a crash, lease expiry, or lost completion response. Completion requires the current worker, attempt ID, and fencing token. External side effects must use the stable workflow/task idempotency key or enforce fencing themselves; this engine does not claim universal exactly-once external effects.

## Quickstart: deterministic offline path

Go 1.27+ is required.

```bash
go test ./...
go test -race ./...
WORKFLOW_API_TOKEN=local-dev-token go run ./cmd/workflowd -store=memory
```

In another terminal, register a worker and submit the example:

```bash
WORKFLOW_API_TOKEN=local-dev-token go run ./cmd/wfworker -server=http://127.0.0.1:8080 -id=worker-a -concurrency=2
WORKFLOW_API_TOKEN=local-dev-token go run ./cmd/wfctl -server=http://127.0.0.1:8080 -file=examples/parallel-fan-in.json
curl -H "Authorization: Bearer ${WORKFLOW_API_TOKEN}" http://127.0.0.1:8080/metrics
```

The in-memory adapter is for deterministic tests and a single-process demo only. The default server store is PostgreSQL and refuses to start without `-database-url`.

## Multi-process PostgreSQL deployment

Docker Desktop and Docker Engine are required for this path. The project-specific Compose name and port avoid unrelated services.

```bash
WORKFLOW_API_TOKEN=local-compose-token docker compose up --build
WORKFLOW_API_TOKEN=local-compose-token go run ./cmd/wfctl -server=http://127.0.0.1:18080 -file=examples/parallel-fan-in.json
curl -H "Authorization: Bearer ${WORKFLOW_API_TOKEN}" http://127.0.0.1:18080/v1/workflows/<id>
docker compose logs scheduler-a scheduler-b worker-a worker-b
docker compose down -v
```

The Compose file contains PostgreSQL, the API service, two independent scheduler processes, and two independent worker processes. `down -v` removes only the project-specific volume created by this Compose application.

## API surface

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/definitions` | Validate/register a versioned definition |
| POST | `/v1/workflows` | Submit an instance with optional idempotency key |
| GET | `/v1/workflows/{id}` | Read workflow and task state |
| GET | `/v1/workflows/{id}/events` | Ordered durable event history |
| POST | `/v1/workflows/{id}/cancel` | Cancel non-terminal work |
| POST | `/v1/workers/register` | Register identity/capabilities |
| POST | `/v1/workers/heartbeat` | Update worker liveness |
| POST | `/v1/tasks/claim` | Transactionally claim ready tasks |
| POST | `/v1/tasks/{workflow}/{task}/renew` | Renew current lease |
| POST | `/v1/tasks/{workflow}/{task}/complete` | Report result with fencing token |
| POST | `/v1/tasks/{workflow}/{task}/fail` | Report retryable/permanent failure |
| GET | `/metrics` | Prometheus-compatible counters |

## Algorithmic notes

Graph validation uses Kahn's algorithm: O(V+E) time and O(V+E) space. The ready queue is ordered by effective priority, deadline urgency, deterministic task ID, and bounded aging. Claims are selected in a transaction using row locks and `SKIP LOCKED`; the claim predicate rechecks dependency completion. A claim increments the durable fencing token and creates an attempt record.

## Evidence

The reference comparison and provenance decisions are in [`references/REFERENCE_ANALYSIS.md`](references/REFERENCE_ANALYSIS.md) and [`references/LICENSE_REVIEW.md`](references/LICENSE_REVIEW.md). Architecture and invariants are in [`docs/architecture.md`](docs/architecture.md). The threat model is in [`docs/threat-model.md`](docs/threat-model.md). Interview preparation is in [`docs/interview-notes.md`](docs/interview-notes.md).

The seeded offline failure trial is reproducible with:

```bash
go run ./cmd/faulttrial -trials 50 -tasks 8 -seed 20261217
```

Its recorded result is in [`reports/fault-trials/2026-12-17-seed-20261217.md`](reports/fault-trials/2026-12-17-seed-20261217.md). It proves the in-memory state machine's lease recovery and stale-owner rejection; it is not evidence of PostgreSQL network failure behavior. The benchmark report records the exact machine and command and makes no production-scale claim.

The process-level PostgreSQL run is recorded in [`reports/integration/2026-12-17-local-multiprocess.md`](reports/integration/2026-12-17-local-multiprocess.md). Docker Compose remains reproducible but unexecuted on this host because Docker Engine was unavailable during validation.

The worker's opt-in `-crash-after-claims` flag is a deterministic fault-injection aid for reproducing lease reassignment; it is disabled by default and is not a production execution mode.

## Security boundary

The API accepts structured JSON and opaque handler names only. It does not run user-supplied code or shell commands. The `workflowd` binary requires a deployment-scoped bearer token; production deployments still need TLS, secret management, per-tenant authorization, payload limits, and handler-level idempotency. See the threat model for what is implemented and what remains deployment responsibility.

## Attribution and license

This repository contains no copied upstream source. It is licensed under Apache-2.0. Design references and upstream license findings are recorded before dependency use. `pgx` is used only as the PostgreSQL driver boundary; its license and version are recorded in the dependency manifest.
