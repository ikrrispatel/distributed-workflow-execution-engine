# Project 006 release evidence

## Published release

- Repository: https://github.com/ikrrispatel/distributed-workflow-execution-engine
- Visibility: public
- Default branch: `master`
- Release: [v0.1.0](https://github.com/ikrrispatel/distributed-workflow-execution-engine/releases/tag/v0.1.0)
- Published release commit: `bcc8250336c3af2ab6cc3fffc9bb22df8c3c8079`
- GitHub Actions quality run: [passed](https://github.com/ikrrispatel/distributed-workflow-execution-engine/actions/runs/50098697400)
- Repository metadata: reviewed description and topics applied.

## Validation evidence

- `go test ./...` — passed.
- `go test -race ./...` — passed.
- `go vet ./...` — passed.
- PostgreSQL 17.12 integration — passed for fencing/recovery, immutable definitions, and concurrent idempotent submission.
- Gitleaks, Semgrep, Trivy (vulnerabilities, secrets, and Docker misconfiguration), and govulncheck — passed.
- Seeded fault trial: 50 trials, 400 tasks, 400 recoveries, 50 stale completions rejected, 0 lost tasks.
- Separate-process fault injection: two schedulers, a crashing worker, a replacement worker, durable succeeded workflow, fencing token increase from 1 to 2 on reassigned tasks.
- Compose YAML validation — passed; Docker Engine was unavailable, so containers were not executed locally.

## Profile synchronization

- Profile README update applied in commit `a031357bd3af1bb4837191963261cc328a4e6d25`.
- Review artifact: `reports/profile-sync/2026-12-17-distributed-workflow-execution-engine.md`.
- Six pin recommendations are recorded for manual profile-pin review; GitHub's available API surface did not provide a supported pin-update mutation.

## Release limitations

The release is a portfolio systems project, not a production-scale or multi-region service. PostgreSQL remains the single coordination dependency. The binary uses a deployment-scoped bearer token; hostile multi-tenant deployments still require TLS, per-worker credentials, tenant authorization, and secret-manager integration.
