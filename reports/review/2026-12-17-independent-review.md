# Independent review — 2026-12-17

## Scope and method

The delegated read-only reviewer “Bernoulli” inspected commit `7ef6be4` using the ProjectForge graph-first rule and reported exact file/line findings. I then reproduced the affected paths locally, implemented remediations, added regression tests, and reran the final checks against the resulting tree. No review agent edited the repository.

## Findings and disposition

| Finding | Priority | Disposition |
|---|---:|---|
| Expired claimed/running tasks could fail to dead-letter in the in-memory adapter | High | Fixed: recovery transitions are legal, transition errors are returned, worker capacity is released, and exhausted-lease regression coverage was added. |
| Definition version content could be mutated or diverge from instantiated tasks | High | Fixed: both adapters treat `(name, version)` as immutable and compare JSON semantically; changed definitions return `ErrConflict`. |
| PostgreSQL idempotent submission used a racy read-then-insert | High | Fixed: submission uses `INSERT ... ON CONFLICT DO NOTHING RETURNING` and reads the committed winner; concurrent integration coverage passes. |
| Network API had no enforced authentication boundary | High | Fixed for the shipped binary: `workflowd` refuses to start without `WORKFLOW_API_TOKEN`, and protected routes require a constant-time bearer-token comparison. Health remains public for liveness. |
| Claim requests could override registered worker capabilities and concurrency | High | Fixed: adapters require request metadata to match registration, load registered capabilities, filter compatible SQL rows before `LIMIT`, and enforce active lease capacity transactionally. |
| Worker shutdown could dead-letter tasks from cancellation | High | Fixed: engine shutdown returns without persisting a cancellation-derived failure; active leases expire for scheduler recovery. |
| Mutation persistence errors were silently discarded | Medium | Fixed: completion/failure errors are logged and counted; stale lease errors remain separately observable. |
| PostgreSQL retry/event/attempt history diverged from memory behavior | Medium | Fixed: retry-scheduled claims emit the ready transition, lease renewal emits an event, and expired attempts are closed as `expired`. |
| Replay accepted impossible histories | Medium | Fixed: replay requires `workflow.created`, validates task-event identity and initial transitions, and rejects premature workflow completion. |
| PostgreSQL scheduling could return incompatible rows before capability filtering | Medium | Fixed: registered capabilities are applied in SQL before the claim limit; deterministic aging is included in ordering. |
| Lease time was described as database-authoritative while the store accepts an injected clock | Medium | Fixed by correcting architecture/interview documentation to describe the explicit synchronized/injected clock contract. |

## Intentional remaining limitations

- The default token is deployment-scoped rather than a per-worker mTLS or signed credential. Hostile multi-tenant deployments still require TLS, per-worker credentials, tenant authorization, and database row-level tenant keys.
- Handler names are opaque routing keys resolved by trusted worker processes; the control plane does not maintain a cross-worker handler catalog.
- Docker Engine was unavailable on this host, so Compose was parsed but not executed. PostgreSQL process-level evidence was executed against a disposable local PostgreSQL instance.

## Final validation observed

- `go test ./...` — passed.
- `go test -race ./...` — passed.
- `go vet ./...` — passed.
- PostgreSQL fencing, recovery, definition immutability, and concurrent idempotency tests — passed with PostgreSQL 17.12.
- Gitleaks, Semgrep, Trivy, and govulncheck — passed after the review remediations.
