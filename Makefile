GO ?= go
GOENV = GOCACHE=/tmp/project006-go-cache GOMODCACHE=/tmp/project006-go-modcache

.PHONY: fmt test race vet bench fault security
fmt:
	$(GOENV) $(GO)fmt -w cmd internal
test:
	$(GOENV) $(GO) test ./...
race:
	$(GOENV) $(GO) test -race ./...
vet:
	$(GOENV) $(GO) vet ./...
bench:
	$(GOENV) $(GO) test ./internal/workflow ./internal/store -run '^$$' -bench . -benchmem -benchtime=300ms
fault:
	$(GOENV) $(GO) run ./cmd/faulttrial -trials 50 -tasks 8 -seed 20261217
security:
	gitleaks detect --source .
	semgrep scan --config auto
	trivy fs --scanners vuln,secret .
