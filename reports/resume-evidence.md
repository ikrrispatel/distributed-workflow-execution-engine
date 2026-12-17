# Resume evidence — Distributed Workflow Execution Engine

## Project title

Distributed Workflow Execution Engine — Go, PostgreSQL, HTTP/JSON, Docker Compose.

## Evidence-backed XYZ bullets

- Built a Go distributed workflow engine that validates dependency graphs in O(V+E), schedules priority/deadline-aware ready tasks, and coordinates registered workers through versioned task state and replayable execution events.
- Implemented lease-based ownership with monotonically increasing fencing tokens and conditional completion; a seeded 50-trial offline fault harness recovered 400 paused task claims and rejected 50 stale-owner completions with zero lost tasks.
- Added PostgreSQL migrations and transactional `FOR UPDATE SKIP LOCKED` claim/completion paths, plus an HTTP control plane, worker client, two-scheduler/two-worker Compose topology, and Prometheus-compatible counters.
- Measured 323,662 ns/op for 2,000-node DAG validation and 7,354 ns/op for the in-memory ready-task claim path on an Apple M4 Pro; these are algorithm/store microbenchmarks, not production capacity claims.

## Actual stack

Go 1.27.5; standard library concurrency/HTTP/JSON; PostgreSQL 17 target; `pgx/v5` 5.11.0 driver; Docker Compose; Gitleaks; Semgrep; Trivy; GitHub Actions.

## ATS keywords

Distributed systems, workflow orchestration, DAG scheduling, PostgreSQL transactions, row-level locking, `SKIP LOCKED`, leases, fencing tokens, optimistic concurrency, idempotency, at-least-once delivery, retry backoff, fault injection, failure recovery, Go, concurrency, HTTP APIs, observability, Prometheus metrics, Docker Compose, race detection, property-based invariants.

## Limitations on interpretation

The fault trial uses the deterministic in-memory adapter. PostgreSQL outage, Docker multi-container, network interruption, and scheduler-failover measurements require Docker/PostgreSQL availability and are not claimed here. The engine does not provide universal exactly-once external effects or built-in production authentication/mTLS.
