# License and provenance review

Date checked: 2026-12-17. No source code is copied from the references below. The implementation uses independent types and algorithms; references inform comparison and design review only.

| Reference | Observed license | Reuse decision |
|---|---|---|
| [ayaangazali/graph-engineering](https://github.com/ayaangazali/graph-engineering) | MIT | Ideas only. Its DAG of specialist subagents, schema hand-offs, verification, and replayable goal graph are relevant to graph execution but not copied. |
| [affaan-m/claude-swarm](https://github.com/affaan-m/claude-swarm) | MIT | Ideas only. Agent subprocess orchestration and terminal visualization are outside this engine's trusted task-handler boundary. |
| [HarnessRouter/harnessrouter](https://github.com/HarnessRouter/harnessrouter) | Apache-2.0 | Ideas only. Its self-hosted API and failure-handling boundary are relevant, but this project does not embed its code or agent runtimes. |
| [temporalio/temporal](https://github.com/temporalio/temporal) | MIT | Comparison only. No dependency or source reuse. |
| [restatedev/restate](https://github.com/restatedev/restate) | Business Source License 1.1 at the inspected version | Comparison only; deliberately no dependency because the license is not an open-source license and the project does not need it. |
| [conductor-oss/conductor](https://github.com/conductor-oss/conductor) / historical Netflix repo | Apache-2.0 for current OSS repository; verify exact version before any reuse | Comparison only; no source reuse. |
| [dapr/dapr](https://github.com/dapr/dapr) | Apache-2.0 | Comparison only; no source reuse. |
| [argoproj/argo-workflows](https://github.com/argoproj/argo-workflows) | Apache-2.0 | Comparison only; no source reuse. |
| [apache/airflow](https://github.com/apache/airflow) | Apache-2.0 | Comparison only; no source reuse. |
| [riverqueue/river](https://github.com/riverqueue/river) | MPL-2.0 | Comparison only; no dependency. Its transactional Postgres queue mechanics are documented as a design reference, not copied. |
| [hibiken/asynq](https://github.com/hibiken/asynq) | MIT | Comparison only; no dependency. |
| [etcd-io/etcd](https://github.com/etcd-io/etcd) | Apache-2.0 | Comparison only; no embedded Raft or etcd code. |
| [hashicorp/raft](https://github.com/hashicorp/raft) | MPL-2.0 | Comparison only; the project explicitly does not reimplement or embed consensus. |
| [jackc/pgx](https://github.com/jackc/pgx) | MIT | Planned dependency at the PostgreSQL adapter boundary; retain its license in dependency metadata and use released module versions only. |
| [open-telemetry/opentelemetry-go](https://github.com/open-telemetry/opentelemetry-go) | Apache-2.0 | Optional planned dependency for trace export; not required by the core algorithm. |

All upstream license statements are based on the linked repository/license pages as inspected on the date above. Dependency licenses must be rechecked from the resolved module graph before release. No third-party source is vendored.
