# Threat model

## Assets and trust boundaries

Assets are workflow definitions, task inputs/outputs, idempotency keys, worker identities, lease ownership, event history, and database credentials. The API boundary is untrusted input. Workers are trusted code that has been granted named handler capability. PostgreSQL is the trusted state authority. External systems are outside the engine trust boundary.

## Threats and controls

| Threat | Control in this repository | Remaining limitation |
|---|---|---|
| Unauthorized workflow submission | Structured validation, explicit handler names, bounded body size, required bearer token in the `workflowd` binary | TLS termination and per-tenant authorization remain deployment policy |
| Worker impersonation | Required bearer token, registered worker metadata, lease ownership predicate, and fencing tokens reject stale ownership | The MVP uses one deployment-scoped token; per-worker mTLS or signed credentials are required for hostile multi-tenant networks |
| Stale completion/replay | Attempt ID, worker ID, fencing token, and state predicate are checked on mutation | External side effects need their own idempotency/fencing check |
| Malicious task input | JSON decoding, unknown-field rejection at API layer, bounded body size | Handler-specific schemas and tenant quotas remain deployment policy |
| Arbitrary code execution | No shell endpoint; only handlers registered in trusted worker process | A compromised worker can perform whatever its host identity permits |
| Resource exhaustion | Bounded request body, worker concurrency, retry budget, timeouts | Per-tenant rate limits and database quotas are not included |
| Secret exposure | No credentials in source; Compose password is explicitly local-only example data | Operators must use secret managers and rotate real credentials |
| Cross-workflow leakage | Task rows are keyed by workflow ID and API paths address a single execution | Tenant authorization and row-level tenant keys must be added before multi-tenant exposure |
| Event tampering | Events are append-only through the store API and replay validates sequence | No cryptographic chain or immutable external audit sink |

## Release checks

Run `gitleaks detect --source .`, `semgrep scan --config auto`, `trivy fs --scanners vuln,secret .`, and `go vet ./...`. A clean scan does not replace authentication, authorization, or deployment review.
