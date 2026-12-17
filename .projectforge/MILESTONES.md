# Engineering milestone plan

Complete this plan after scope classification and before implementation. Mark
each row `not_applicable`, `planned`, `in_progress`, `validated`, `committed`,
or `blocked`. Select only milestones justified by this project's actual scope;
do not create work to fill a contribution target.

| ID | Milestone | Applicable | Applicability rationale | Validation command/evidence | Commit | Status | Commit rationale |
|---|---|---|---|---|---|---|---|
| M01 | Architecture and distributed-system specification | yes | Flagship distributed-systems project requires explicit consistency, failure, and non-goal boundaries. | `docs/architecture.md`, `references/REFERENCE_ANALYSIS.md` review | — | in_progress | — |
| M02 | Core data structures and workflow domain models | yes | Workflow/task/attempt/lease/event types are the independently testable core. | `go test ./internal/workflow/...` | — | planned | — |
| M03 | DAG validation and scheduling algorithms | yes | DAG correctness, readiness, priority, fairness, and backpressure are primary differentiation. | `go test ./internal/workflow/... -run 'TestGraph|TestScheduler'` and benchmarks | — | planned | — |
| M04 | Persistence schema and migrations | yes | Durable coordination is required; PostgreSQL is the production path and SQLite supports offline tests. | `go test ./internal/store/...`, migration smoke test | — | planned | — |
| M05 | Transactional state transitions and event history | yes | Durable state machine and deterministic replay are core acceptance criteria. | state-machine and replay tests | — | planned | — |
| M06 | Worker registration, leases, heartbeats, and fencing | yes | Multi-process ownership and stale-worker rejection are core distributed invariants. | lease concurrency and fencing tests | — | planned | — |
| M07 | Retry, timeout, cancellation, and idempotency semantics | yes | Failure recovery must be bounded and externally honest about at-least-once execution. | retry/idempotency/fault tests | — | planned | — |
| M08 | API contracts and worker SDK | yes | A usable HTTP API and restricted registered-handler SDK make the engine reproducible. | API contract tests and examples | — | planned | — |
| M09 | Multi-node integration and scheduler coordination | yes | Separate processes, scheduler failover, and worker recovery require integration evidence. | `go test ./tests/integration/...`; local process harness | — | planned | — |
| M10 | Observability and operational interface | yes | Correlation, metrics, traces, and state inspection are required for distributed diagnosis. | metrics endpoint tests and operational docs | — | planned | — |
| M11 | Fault-injection and recovery evaluation | yes | Controlled crashes, lease expiry, duplicate delivery, and DB interruption are project-specific evidence. | seeded fault trials in `reports/experiments/` | — | planned | — |
| M12 | Performance optimization and reproducible benchmarks | yes | Scheduling, claim latency, recovery, and no-op throughput require measured evidence. | `go test -bench ./...`, benchmark report | — | planned | — |
| M13 | Security controls and dependency review | yes | Authentication boundaries, handler registration, input limits, and scans are release requirements. | Gitleaks, Semgrep, Trivy, govulncheck or documented tool limitation | — | planned | — |
| M14 | Unit, property, race, and integration testing | yes | Concurrency and state invariants need layered automated validation. | `go test ./...`, `go test -race ./...`, coverage report | — | planned | — |
| M15 | CI/CD and release automation | yes | Formatting, tests, security, migrations, and lightweight distributed validation must be reproducible. | GitHub Actions workflow lint/review | — | planned | — |
| M16 | Documentation, interview notes, and resume evidence | yes | Portfolio handoff requires architecture, limits, provenance, measured results, and ATS evidence. | README, docs, reports review | — | planned | — |
| M17 | Independent review and remediation | yes | A separate correctness/security/performance review is required before release. | review checklist and regression tests | — | planned | — |
| M18 | Release preparation and publication evidence | yes | Public release requires quality manifest, clean history, identity, release notes, and profile artifact. | ProjectForge portfolio/publication gate | — | planned | — |
| M19 | Frontend functionality and browser validation | no | The scoped deliverable uses a functional CLI/API and text operational view; no browser UI is needed for the core proof. | Not applicable: avoid a decorative dashboard. | — | not_applicable | Not applicable by scope. |
| M20 | External paid-service integrations | no | The default application must run locally without paid services or cloud credentials. | Not applicable: local PostgreSQL/SQLite only. | — | not_applicable | Not applicable by scope. |

## Commit contract

Each terminal row must name one coherent commit and link to focused test,
security, benchmark, review, or documentation evidence. A commit may cover
multiple rows only when the changes are inseparable and independently
explainable; record `shared: ...` or `inseparable: ...` in the final column.
Never split trivial edits, create empty commits, backdate work, or commit a
milestone whose required validation is absent.

## Session handoff

Update `.projectforge/STATUS.md` after each committed milestone with the phase,
validation result, commit, remaining blockers, and next milestone. Update
`.projectforge/DECISIONS.md` when the milestone changes architecture, scope,
dependencies, or risk.
