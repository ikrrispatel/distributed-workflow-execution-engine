# Project plan

## Classification

- Domain: distributed systems and backend engineering.
- Complexity: flagship.
- Scope: a general-purpose DAG execution engine in Go with a PostgreSQL-backed durable coordination path, an offline SQLite/in-memory test adapter, a small HTTP API, a worker SDK, and a reproducible multi-process local harness.
- Differentiation: the core proof is dependency-aware scheduling, durable task ownership, lease expiry, monotonically increasing fencing tokens, safe stale completion rejection, and event replay. It is not an agent framework, a cloud wrapper, or a single-host goroutine demo.

## Acceptance criteria

1. Invalid workflow graphs are rejected deterministically with cycle, missing-dependency, duplicate-ID, and disconnected-graph coverage.
2. Independent tasks execute in parallel while fan-in waits for all dependencies; priority and bounded concurrency are observable.
3. Every task state change is version-checked and evented; replay reconstructs state without executing handlers.
4. Claims are atomic, lease ownership is time-bounded, and stale fencing tokens cannot complete a reassigned task.
5. Retries use bounded exponential backoff with jitter, deadlines, cancellation, and dead-letter outcomes.
6. Duplicate submissions and duplicate completions are idempotent; the documented guarantee is at-least-once task delivery and exactly-once internal transition application per accepted version.
7. At least two independent worker processes and two scheduler processes are exercised by a local process test harness; database-backed integration is included when PostgreSQL is available.
8. Security scans, race tests, benchmarks, architecture docs, license review, and independent review are recorded with actual results.

## Non-goals

- Universal exactly-once external side effects.
- Reimplementing Raft, a broker, a general-purpose container sandbox, or an arbitrary shell execution API.
- Claiming PostgreSQL high availability; PostgreSQL is the authoritative coordination service in the default distributed deployment.
- A production multi-region or geo-distributed cluster.
- A decorative web dashboard whose values are not sourced from engine state.

## Work order and evidence

Implementation proceeds M01 through M18 in `.projectforge/MILESTONES.md`. Each terminal milestone gets focused tests, a status entry, and one meaningful commit. The final gate runs `go test ./...`, race tests, benchmarks, scans, `scripts/validate_milestones.py`, and `scripts/project_quality_gate.sh` where the toolchain permits.

## Environment checkpoint

The initial host preflight on 2026-12-17 found Homebrew, Docker CLI, Compose, Hyperfine, Gitleaks, Semgrep, and Trivy installed; Go and `psql` absent; Docker Engine unavailable; and the sandbox GitHub credential invalid. Go installation was requested through the documented authorized package-manager path. PostgreSQL and Docker integration evidence will be marked blocked unless the local services become available; offline tests remain mandatory.
