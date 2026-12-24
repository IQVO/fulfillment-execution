# Fulfillment Execution — local quality gate.
#
# These targets mirror the sensors in .github/workflows/ci.yml so the same
# feedback is available locally, before a commit, instead of only post-push.
# `make check` is the fast self-correction loop; `make check-all` is the
# fuller gate to run before pushing.

GOLANGCI_LINT_VERSION := v2.13.1
COVERAGE_THRESHOLD    := 90
COVERPKG              := ./internal/domain/...,./internal/application/...
# Every class-A (stateful aggregate) domain package, mutated one per gremlins invocation on every PR
# (gremlins unleash takes exactly one path). The single list behind `make mutation-fast` and CI.
MUTATION_FAST_PKGS    := ./internal/domain/task ./internal/domain/workbatch ./internal/domain/package ./internal/domain/station ./internal/domain/consolidation ./internal/domain/equipmentneed

.PHONY: help build vet fmt fmt-check lint test coverage integration bdd contract arch-test mutation mutation-fast vuln check check-all

help: ## Show the available targets
	@echo "Fulfillment Execution — make targets"
	@echo ""
	@echo "  help          Print this message (default target)"
	@echo "  build         go build ./..."
	@echo "  vet           go vet ./..."
	@echo "  fmt           gofmt -w . (formats in place)"
	@echo "  fmt-check     Fail if any file is not gofmt-clean"
	@echo "  lint          golangci-lint run ./... (pinned $(GOLANGCI_LINT_VERSION) in CI)"
	@echo "  test          go test ./... -race (unit + httptest + bdd; no DB needed)"
	@echo "  coverage      Coverage run + $(COVERAGE_THRESHOLD)% gate (same command as CI)"
	@echo "  integration   Postgres/Kafka integration tests — needs Docker (testcontainers; no DATABASE_URL)"
	@echo "  bdd           godog/Gherkin acceptance tests"
	@echo "  contract      scripts/contract-test.sh — Schemathesis vs apis/openapi.yaml"
	@echo "                (boots the service in-memory; needs st: pip install"
	@echo "                 'schemathesis==4.28.0')"
	@echo "  arch-test     Hexagonal architecture fitness tests (arch-go)"
	@echo "  mutation-fast Fast blocking mutation subset (every class-A domain package: $(MUTATION_FAST_PKGS)), honors .gremlins.yaml"
	@echo "  mutation      Exhaustive mutation run over ./internal/domain (slow, ~scheduled CI job)"
	@echo "  vuln          govulncheck ./... (known CVEs in deps + stdlib)"
	@echo "  prop           property tests (rapid) at 1000 checks per property"
	@echo "  fuzz-smoke     every Fuzz* target for $(FUZZTIME) each (CI prop-fuzz job; not in check)"
	@echo "  check         FAST pre-commit bundle: fmt-check vet build lint test"
	@echo "  check-all     check + coverage arch-test bdd (pre-push gate)"
	@echo ""
	@echo "  Hooks: run 'lefthook install' once to activate the pre-commit/pre-push hooks."

build: ## go build ./...
	go build ./...

vet: ## go vet ./...
	go vet ./...

fmt: ## Format the tree in place
	gofmt -w .

fmt-check: ## Fail if the tree is not gofmt-clean
	@out=$$(gofmt -l .); \
	if [ -n "$$out" ]; then \
		echo "gofmt: the following files are not formatted:"; \
		echo "$$out"; \
		echo "run 'make fmt' to fix"; \
		exit 1; \
	fi; \
	echo "gofmt: clean"

lint: ## golangci-lint run ./...
	@if ! command -v golangci-lint >/dev/null 2>&1; then \
		echo "golangci-lint is not installed."; \
		echo "install the version CI pins with:"; \
		echo "  go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)"; \
		exit 1; \
	fi
	golangci-lint run ./...

test: ## Unit + httptest + bdd layers (no DB)
	go test ./... -race

# The ONLY definition of the coverage scope and gate: the CI `test` job runs
# `make coverage` (gap 16d). Harness repo_lint rule R11 (coverage-scope)
# forbids a workflow running `go test -coverpkg=...` itself, so the package
# set cannot drift again. Change the scope or threshold here only.
coverage: ## Coverage run plus the CI coverage gate
	go test ./... -race -coverprofile=coverage.out -coverpkg=$(COVERPKG)
	@COVERAGE=$$(go tool cover -func=coverage.out | awk '/^total:/ {print $$3}' | tr -d '%'); \
	echo "Coverage: $${COVERAGE}% (gate: $(COVERAGE_THRESHOLD)%, scope: $(COVERPKG))"; \
	if [ -n "$$GITHUB_STEP_SUMMARY" ]; then \
		echo "### Coverage: $${COVERAGE}% (gate: $(COVERAGE_THRESHOLD)%, scope: \`$(COVERPKG)\`)" >> "$$GITHUB_STEP_SUMMARY"; \
	fi; \
	if awk -v c="$$COVERAGE" -v t="$(COVERAGE_THRESHOLD)" 'BEGIN { exit !(c < t) }'; then \
		echo "::error::coverage $${COVERAGE}% is below the $(COVERAGE_THRESHOLD)% gate"; \
		exit 1; \
	fi

# Needs Docker only: every integration test boots its own Postgres/Kafka via
# testcontainers (no external DATABASE_URL, no `docker compose up`).
integration: ## Postgres/Kafka integration tests — needs Docker (testcontainers)
	go test -tags=integration ./... -race -count=1

bdd: ## godog/Gherkin acceptance tests
	go test ./... -run TestFeatures -v

# Property-based contract tests against apis/openapi.yaml — mirrors the
# `contract` CI job. Not part of check/check-all (needs Python tooling
# installed); CI runs it as its own job on every push and PR.
contract: ## Schemathesis contract tests (needs `st` on PATH)
	./scripts/contract-test.sh

arch-test: ## Architecture fitness tests
	go test ./internal/architecture/... -v

mutation-fast: ## Fast blocking mutation subset (thresholds come from .gremlins.yaml)
	@if ! command -v gremlins >/dev/null 2>&1; then \
		echo "gremlins is not installed."; \
		echo "install the version CI pins with:"; \
		echo "  go install github.com/go-gremlins/gremlins/cmd/gremlins@v0.6.0"; \
		exit 1; \
	fi
	for p in $(MUTATION_FAST_PKGS); do gremlins unleash "$$p" || exit 1; done

mutation: ## Exhaustive mutation run over the whole domain layer (slow)
	@if ! command -v gremlins >/dev/null 2>&1; then \
		echo "gremlins is not installed."; \
		echo "install the version CI pins with:"; \
		echo "  go install github.com/go-gremlins/gremlins/cmd/gremlins@v0.6.0"; \
		exit 1; \
	fi
	gremlins unleash ./internal/domain --workers 1 --timeout-coefficient 30

vuln: ## Known CVEs in the dependency graph and the Go stdlib
	@if ! command -v govulncheck >/dev/null 2>&1; then \
		echo "govulncheck is not installed."; \
		echo "install it with:"; \
		echo "  go install golang.org/x/vuln/cmd/govulncheck@v1.10.0"; \
		exit 1; \
	fi
	govulncheck ./...

# --- property-based and fuzz tests (harness-template v4, fleet rule property-and-fuzz-testing) ---------
# Property tests use pgregory.net/rapid (`rapid.Check`, `rapid.T.Repeat`); fuzz tests are native Go `Fuzz*`.
# Both already run under `make test` (rapid at its default 100 checks, fuzz targets on their committed seed
# corpus), so these two targets only turn the volume up.
FUZZTIME ?= 10s
prop: ## property tests at 1000 checks per property (only the packages that import rapid)
	GO=$(GO) ./scripts/prop.sh 1000

fuzz-smoke: ## every Fuzz* target for $(FUZZTIME) each (the CI prop-fuzz job and the nightly run this)
	GO=$(GO) ./scripts/fuzz-smoke.sh $(FUZZTIME)

check: fmt-check vet build lint test ## Fast pre-commit bundle
	@echo "check: OK"

check-all: check coverage arch-test bdd ## Fuller pre-push gate (no DB, no mutation)
	@echo "check-all: OK"

# --- agent harness (harness-template v3) -----------------------------------
.PHONY: check-fast guide-lint harness-test
# Fast local gate used by the agent Stop hook: format, vet, fitness tests, and the tests of
# the packages changed vs HEAD. The full gate stays `make check` / `make check-all`.
check-fast: fmt-check vet arch-test
	@pkgs="$$(python3 scripts/harness/hook.py changed-pkgs)"; \
	if [ -n "$$pkgs" ]; then go test $$pkgs; else echo "check-fast: no changed Go packages"; fi

guide-lint: ## lint agent guides: skills load, references resolve, context budget
	python3 scripts/harness/guide_lint.py

harness-test: ## unit-test the agent hooks (pre/post/stop)
	python3 scripts/harness/test_hook.py
	python3 scripts/harness/test_red_issue.py
