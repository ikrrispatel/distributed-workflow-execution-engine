# Distributed-systems interview notes

## Why PostgreSQL instead of Raft?

The engine needs durable compare-and-swap state, leases, and a queryable audit log, not a new consensus implementation. PostgreSQL transactions and row locks provide the single coordination authority. This is simpler to reason about and honest about the availability boundary. etcd/hashicorp/raft are appropriate when the coordination state itself must be replicated independently; this project deliberately does not claim that.

## Why at-least-once?

The worker can perform a side effect and crash before recording completion. Retrying after the lease expires is safer than losing the task, but may execute the handler twice. A stable idempotency key and fencing token make duplicate internal transitions harmless; the external side effect must participate in that contract.

## Why are fencing tokens needed if there is a lease timeout?

Time-based expiry tells the coordinator that ownership may be reassigned. It does not stop a paused process from waking up and writing. A monotonically increasing token lets the store reject the old attempt after reassignment. This protects engine state, not an external system that ignores the token.

## What is the linearization point?

For PostgreSQL, the conditional `UPDATE` inside the transaction is the claim/completion linearization point, and the transaction commit makes the event and state mutation visible together. For the test adapter, the mutex-protected mutation is the linearization point.

## DAG complexity

Kahn's algorithm maintains indegree counts and an outgoing adjacency list: O(V+E) time and space. A priority ready queue adds O(log V) insertion/selection. The engine validates before submission so execution never begins from a cyclic or missing-dependency graph.

## Recovery sequence

Worker pause → the injected/synchronized lease clock expires the lease → scheduler reconciliation marks retry-scheduled or dead-lettered → another worker claims with a larger fencing token → old completion is rejected → new worker completion advances dependents.

## Honest limitations

PostgreSQL is a single coordination dependency. The current API uses one deployment-scoped bearer token; hostile multi-tenant deployments still need TLS, per-worker credentials, and authorization. The offline fault harness does not simulate kernel/network partitions or PostgreSQL failover. Performance numbers are microbenchmarks of the in-memory algorithm, not production capacity.
