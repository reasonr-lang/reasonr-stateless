GO ?= go
# The tests run the kind on the engine's in-memory store with the example
# models of the compiler module the engine requires; the taxi example
# requires the auth module by version: make modules puts it into the module
# cache. The models are outside this module, and go test does not recheck
# such files when it reuses a cached result: -count=1.
COMPILER = $$($(GO) list -m -f '{{.Dir}}' github.com/reasonr-lang/reasonr-compiler)

.PHONY: all check fmt-check vet lint test test-race modules api-diff

all: check

check: fmt-check vet lint test

fmt-check:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

vet:
	$(GO) vet ./...

lint:
	staticcheck ./...

test: modules
	$(GO) test -count=1 ./...

test-race: modules
	$(GO) test -race -count=1 ./...

modules:
	$(GO) build -o bin/reasonr github.com/reasonr-lang/reasonr-compiler/cmd/reasonr
	cd "$(COMPILER)/examples/taxi" && $(CURDIR)/bin/reasonr mod download

# The Go API changes since the last release (compiler plan 0056, F3): an
# incompatible one fails unless a commit says why (Breaks-API: <why>).
api-diff:
	ci/api-diff.sh .

# The stages of continuous delivery (reasonr-release): commit — the fast
# checks, no service, run before every commit by .githooks/pre-commit
# (git config core.hooksPath .githooks) and first in a release, every
# repository at once; acceptance — the slower checks, against the
# services (REASONR_TEST_*), after it.
.PHONY: commit acceptance
commit: fmt-check vet lint test
acceptance:
