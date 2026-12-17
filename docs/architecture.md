# Architecture and consistency model

## System boundary

The engine has four logical services:

1. **API** accepts versioned workflow definitions, submissions, status/history queries, and cancellation. The `workflowd` binary requires a bearer token; handler names are opaque routing keys resolved by trusted workers.
2. **Scheduler** scans durable ready work, applies priority/deadline/fairness policy, and performs transactional claims. Multiple schedulers may compete; duplicate ownership is prevented by the claim predicate and lease row update.
3. **Worker** registers identity/capabilities, polls for claims, executes a registered handler, renews its lease, and reports success/failure using the attempt's fencing token.
4. **PostgreSQL** is the authoritative coordination store. Workflow definitions, instances, task instances, dependencies, leases, attempts, idempotency records, and events are durable rows. SQLite/in-memory adapters exist only for deterministic local tests.

## State and invariants

Workflow states are `pending`, `running`, `succeeded`, `failed`, `cancelled`, and `dead_lettered`. Task states are `pending`, `ready`, `claimed`, `running`, `succeeded`, `retry_scheduled`, `failed`, `timed_out`, `cancelled`, and `dead_lettered`.

- A task is ready only if every dependency is terminal-success.
- A task has at most one active lease in the authoritative store.
- A completion mutates a task only when attempt ID, worker ID, and fencing token match the current ownership row.
- Fencing tokens increase on every new ownership generation. A delayed worker cannot overwrite the newer owner.
- State version increments on accepted transitions; compare-and-swap rejects stale updates.
- Event append and state mutation share one transaction in PostgreSQL.
- Replay reads events and never invokes a registered handler.

## Coordination and time

The PostgreSQL transaction commit is the linearization point. The store API receives an explicit clock value so integration tests and the in-memory adapter can deterministically inject expiry; production callers should source it from a synchronized service clock. The model assumes bounded transaction latency and that a worker cannot write after the database has rejected its stale token. Fencing protects engine state; it does not protect an external system unless that system also checks the token or idempotency key.

Schedulers do not form a separate consensus cluster. They compete on rows and can continue after one scheduler terminates. PostgreSQL remains a single coordination dependency and its failure is an availability limitation, not a split-brain-safe multi-region design.

## Scheduling

Ready tasks are selected by effective priority, deadline urgency, and aging. A bounded per-worker concurrency budget provides backpressure. The implementation keeps a FIFO strategy as a baseline for benchmark comparison. Dependency discovery is O(V+E) after adjacency construction; Kahn topological validation is O(V+E); ready-queue insertion is O(log V).

## Execution guarantees

The engine provides at-least-once task delivery. Internal state transitions are version-checked and durable, while handler execution may repeat after a lost completion acknowledgement or lease expiry. Users must make handlers idempotent using the stable execution/task idempotency key. The engine provides duplicate completion suppression and stale-attempt rejection; it cannot make arbitrary external side effects exactly once.

## Failure paths

Worker crash: lease expires, reconciliation returns the task to ready or schedules a retry. Scheduler crash: another scheduler continues competing for ready rows. Process restart: state and events are loaded from the store. Permanent failure or retry exhaustion: task becomes dead-lettered and workflow terminal failure is recorded. Cancellation propagates to pending/ready work and cooperative cancellation is passed to running handlers.
