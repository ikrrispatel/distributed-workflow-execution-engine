# Engineering decisions

## D001 — PostgreSQL is the coordination authority; no embedded consensus protocol

PostgreSQL transactions, row locks, `SKIP LOCKED`, and database time provide the authoritative claim/lease/state boundary. Multiple schedulers compete safely through transactional claims; an optional advisory-lock leader lease is only an optimization. This keeps the failure model explicit and avoids a superficial Raft implementation. The trade-off is that PostgreSQL availability bounds platform availability.

## D002 — At-least-once delivery with fencing and idempotency

The engine may run a handler more than once after a worker pause or lease expiry. A task attempt carries a durable idempotency key and fencing token. Completion requires the current token and lease owner; duplicate completion is a no-op or a conflict. External effects must enforce their own idempotency key; the engine does not claim universal exactly-once side effects.

## D003 — Go standard library first, PostgreSQL adapter kept narrow

The core engine uses standard-library Go packages to keep the algorithm independently reviewable and easy to run offline. The PostgreSQL adapter uses `pgx` only at the persistence boundary. A deterministic in-process adapter supports unit/property/race tests; it is not the default distributed deployment.

## D004 — HTTP API plus typed worker SDK

HTTP/JSON is sufficient for the small control-plane API and easy to inspect with curl. Workers use a typed client and registered handler names; the server never accepts arbitrary shell or code execution.

## D005 — Event log is audit/replay, not a command log that re-executes effects

Events are append-only records of accepted state transitions. Replay validates and reconstructs state from recorded events only. It never invokes a task handler or repeats an external side effect.
