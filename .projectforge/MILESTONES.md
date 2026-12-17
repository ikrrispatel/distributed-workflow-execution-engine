# Engineering milestone plan

Complete this plan after scope classification and before implementation. Mark
each row `not_applicable`, `planned`, `in_progress`, `validated`, `committed`,
or `blocked`. Select only milestones justified by this project's actual scope;
do not create work to fill a contribution target.

| ID | Milestone | Applicable | Applicability rationale | Validation command/evidence | Commit | Status | Commit rationale |
|---|---|---|---|---|---|---|---|
| M01 | Architecture and distributed-system specification | yes | Flagship distributed-systems project requires explicit consistency, failure, and non-goal boundaries. | `docs/architecture.md`, `references/REFERENCE_ANALYSIS.md` review | `9c0f5cd` | committed | Architecture, reference, license, plan, and decision documents are inseparable specification evidence. |
| M02 | Core data structures and workflow domain models | yes | Workflow/task/attempt/lease/event types are the independently testable core. | `go test ./internal/workflow/...` passed | `bc3caf8` | committed | shared: core types and their focused tests are inseparable. |
| M03 | DAG validation and scheduling algorithms | yes | DAG correctness, readiness, priority, fairness, and backpressure are primary differentiation. | graph tests and benchmark implementation committed; measured report follows | `bc3caf8` | committed | shared: graph and scheduler primitives are implemented with the state model. |
| M04 | Persistence schema and migrations | yes | Durable coordination is required; PostgreSQL is the production path and SQLite supports offline tests. | memory tests passed; PostgreSQL migration/integration evidence follows | `bc3caf8` | committed | shared: schema, store interface, memory adapter, and PostgreSQL adapter are one persistence boundary. |
| M05 | Transactional state transitions and event history | yes | Durable state machine and deterministic replay are core acceptance criteria. | replay/state tests passed | `bc3caf8` | committed | shared: transition, event, and store mutation paths are inseparable. |
| M06 | Worker registration, leases, heartbeats, and fencing | yes | Multi-process ownership and stale-worker rejection are core distributed invariants. | concurrency, PostgreSQL fencing, and remote lease-renewal implementation passed | `22f6fcc` | committed | shared: this hardening commit depends on the lease implementation in `bc3caf8` and adds the remote-worker safety fix. |
| M07 | Retry, timeout, cancellation, and idempotency semantics | yes | Failure recovery must be bounded and externally honest about at-least-once execution. | retry/recovery/idempotency tests passed | `bc3caf8` | committed | shared: retry, cancellation, recovery, and idempotent submission are cross-layer behavior. |
| M08 | API contracts and worker SDK | yes | A usable HTTP API and restricted registered-handler SDK make the engine reproducible. | API contract tests passed; CLI/SDK committed | `bc3caf8` | committed | shared: API routes and typed client must evolve together. |
| M09 | Multi-node integration and scheduler coordination | yes | Separate processes, scheduler failover, and worker recovery require integration evidence. | PostgreSQL process harness: two schedulers, two workers, worker termination, durable succeeded state | `9c431d3` | committed | shared: process-level evidence is documented in `reports/integration/2026-12-17-local-multiprocess.md`; Docker run is unavailable on this host. |
| M10 | Observability and operational interface | yes | Correlation, metrics, traces, and state inspection are required for distributed diagnosis. | metrics endpoint and state/history API committed; operational docs follow | `bc3caf8` | committed | shared: operational counters and inspection endpoints are part of the API surface. |
| M11 | Fault-injection and recovery evaluation | yes | Controlled crashes, lease expiry, duplicate delivery, and DB interruption are project-specific evidence. | seeded 50-trial lease recovery and stale completion report | `9c431d3` | committed | shared: fault command and durable evidence report are inseparable. |
| M12 | Performance optimization and reproducible benchmarks | yes | Scheduling, claim latency, recovery, and no-op throughput require measured evidence. | deterministic DAG/claim benchmark report | `9c431d3` | committed | shared: benchmark code is in `bc3caf8`; this commit records the exact environment and limitations. |
| M13 | Security controls and dependency review | yes | Authentication boundaries, handler registration, input limits, and scans are release requirements. | Gitleaks, Semgrep, Trivy, govulncheck passed; threat model committed | `9c431d3` | committed | shared: security boundary documentation and CI scan policy are inseparable. |
| M14 | Unit, property, race, and integration testing | yes | Concurrency and state invariants need layered automated validation. | `go test ./...` and `go test -race ./...` passed | `bc3caf8` | committed | shared: tests are committed with the invariants they protect. |
| M15 | CI/CD and release automation | yes | Formatting, tests, security, migrations, and lightweight distributed validation must be reproducible. | pinned-action GitHub Actions workflow committed; local YAML config passes | `9c431d3` | committed | shared: CI workflow and release evidence are one reproducibility surface. |
| M16 | Documentation, interview notes, and resume evidence | yes | Portfolio handoff requires architecture, limits, provenance, measured results, and ATS evidence. | README, threat model, interview notes, benchmarks, fault and resume reports | `9c431d3` | committed | shared: documentation artifacts are intentionally committed together as the handoff surface. |
| M17 | Independent review and remediation | yes | A separate correctness/security/performance review is required before release. | `reports/review/2026-12-17-independent-review.md`; `go test ./...`; `go test -race ./...`; `go vet ./...`; PostgreSQL integration; security scans | `6804772` | committed | Delegated read-only review findings were reproduced, remediated, regression-tested, and documented in one coherent hardening commit. |
| M18 | Release preparation and publication evidence | yes | Public release requires quality manifest, clean history, identity, release notes, and profile artifact. | `.projectforge/RELEASE.md`; public repository; v0.1.0; passed Actions run; profile-sync artifact | `a0a3417` | committed | Published the validated release, recorded public URLs and verification evidence, and synchronized the reviewed profile README. |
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
