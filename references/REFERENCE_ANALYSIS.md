# Reference analysis and improvement matrix

Date: 2026-12-17. Scope: the three vault-supplied references and the required alternatives in the project brief. Research used public repository README/license pages and project-local vault context. This is an architecture comparison, not a benchmark reproduction.

## Reference comparison

| System | Scheduling / execution model | Persistence / coordination | Worker model | Failure recovery | Operational trade-off |
|---|---|---|---|---|---|
| graph-engineering | Explicit DAG of specialist agents with schema hand-offs, adversarial verification, and replayable goal graph | Persistent goal graph; source page emphasizes replay rather than a durable database contract | Specialist agent subprocesses | Verification and replay are first-class | Strong graph provenance; narrower agent scope and not a general durable worker platform |
| claude-swarm | Decomposes tasks across Claude Code agents and presents terminal visualization | Agent/session coordination; not a PostgreSQL task-ownership design | Claude subprocesses | Process orchestration and UI-level progress | Useful operator experience; model/runtime trust boundary is unsuitable for arbitrary public task execution |
| HarnessRouter | Unified HTTP/API protocol for sessions, streaming, cancellation, and failure handling | Self-hosted single-box control plane; protocol/API is primary | Pluggable harness backends | Cancellation and backend failure handling | Good API boundary; requires model/harness runtimes and is not a DAG dependency scheduler |
| Temporal | Durable execution with workflow code, event/history persistence, task queues, retries, timers, and server services | Durable service persistence with task queues; substantial service surface | Language SDK workers polling task queues | Durable workflow replay plus retry/timeouts | Deep production maturity; large platform and deterministic workflow-code model |
| Restate | Durable execution, promises/timers, stateful entities, workflow-as-code | Durable log/state runtime and service protocol | Polyglot services/entities | Durable replay, retries, and suspensions | Elegant developer model; inspected version uses BSL 1.1 and is broader than this focused engine |
| Conductor | JSON/code workflows, decide loop, task queues, retries, timeouts, UI | Pluggable persistence historically Redis/Cassandra/Elasticsearch | Polyglot polling workers | Sweeper/decide loop and persisted checkpoints | Broad orchestration surface and operational dependencies |
| Dapr Workflows | Code-authored chains, fan-out/fan-in, timers, child workflows, external events | Dapr runtime and pluggable state stores | Activities hosted by Dapr applications | Automatic resume after process/node failures | Strong platform integration; workflow semantics are coupled to a larger runtime |
| Argo Workflows | Kubernetes-native DAG/steps and controller reconciliation | Kubernetes API/etcd as control plane | Pods/containers | Controller reconciliation and pod retries | Excellent container-native batch story; requires Kubernetes and pod scheduling |
| Airflow | DAG authoring with scheduler/executor and periodic orchestration | Metadata database plus executor/broker integrations | Operators/executor workers | Retries, task instances, scheduler reconciliation | Strong data-platform operations; heavier than a minimal task engine and not primarily lease/fencing research |
| River | Transactional Postgres-backed jobs, retries, scheduling, unique jobs, `SKIP LOCKED`-style queue mechanics | PostgreSQL/SQLite; transactional enqueue and worker rows | Typed Go workers with queue concurrency | Retry, rescue, cancellation, transactional completion | Closest queue-level comparator; lacks this project's dependency graph, event replay, fencing study, and scheduler failover evidence |
| Asynq | Redis queue polling with priorities, retries, scheduled tasks, concurrency | Redis broker and task state | Registered Go handlers | Retry and archive/dead-letter behavior | Simple and effective; Redis dependency and queue semantics differ from durable DAG coordination |
| etcd | Linearizable KV with Raft consensus and strong operational guarantees | Replicated Raft log | Clients rather than workflow workers | Consensus and quorum-based recovery | Appropriate coordination substrate, but reimplementing consensus is out of scope |
| hashicorp/raft | Reusable Raft consensus library with pluggable storage/transport | Caller-provided log/FSM/storage | Consensus nodes | Leader election, replication, compaction | Correct primitive; adds a consensus subsystem that PostgreSQL already supplies for this local platform |
| pgx | PostgreSQL-native Go driver and pool boundary | PostgreSQL | N/A | Driver/database errors surfaced to caller | Appropriate narrow dependency for authoritative persistence |
| OpenTelemetry Go | API/SDK for traces, metrics, and propagation | Exporter-dependent | Cross-service instrumentation | Observability, not recovery | Standard observability boundary; keep core build usable without collector |

## Independent technical differentiation matrix

| Requirement | Existing reference pattern | Project 006 decision | Evidence required |
|---|---|---|---|
| DAG correctness | Agent/DAG or platform-specific graphs | Independent graph validator with cycle detection, topological ordering, dependency validation, and ready-set discovery | Unit/property tests including deep and large DAGs |
| Durable ownership | Durable runtimes or queue rows | PostgreSQL task rows with lease expiration, DB time, attempt ID, and fencing token | Concurrent claim/expiry/stale-completion tests |
| Scheduling | Task queues, controller loops, or workflow deciders | Priority + deadline-aware ready queue with bounded concurrency and fairness aging; FIFO baseline | Benchmark wait/throughput/fairness comparison |
| Consistency | Service-specific history/state stores | PostgreSQL transaction is the linearization point for state transitions; append event in same transaction | Isolation/concurrency tests and documented limitations |
| Recovery | Replay/durable code or pod reconciliation | Reconciliation after worker/scheduler restart; retry with bounded budget and dead-letter state | Seeded fault trials and recovery latency report |
| Side effects | Framework-dependent idempotency | Stable execution ID + attempt ID + idempotency key; no universal exactly-once claim | Duplicate completion and handler idempotency tests |
| Scope | Large platforms or specialized agent systems | Small inspectable Go engine with explicit handler registry, HTTP API, CLI/process harness | README, API tests, and process-level evidence |

## Improvement matrix

| Observed gap | Improvement | Validation |
|---|---|---|
| References differ in graph semantics and queue semantics | Make DAG validation and dependency readiness a first-class package with complexity notes | `go test`, benchmarks, invalid-graph corpus |
| Queue systems commonly separate delivery from state transition evidence | Append transition events transactionally and replay state without executing handlers | Replay/property tests |
| Lease systems can hide stale-owner hazards | Require current fencing token and owner on every mutating completion path | stale worker regression test |
| Platform engines can obscure consistency assumptions | Document PostgreSQL as authority, DB time as clock, and external-effect limitation | architecture and threat-model review |
| Large frameworks make local failure experiments expensive | Include a deterministic in-process adapter and a separate process harness with fault switches | seeded local experiments |
| Metrics are often presented without methodology | Emit raw measurements with workload/configuration/hardware and negative results | benchmark report and scripts |
