.PHONY: all build test test-short race cover fmt fmt-check vet check stress demo cluster docker clean help

GO ?= go
PKGS := ./...

all: check build test ## Format check, vet, build and test

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

build: ## Build all binaries into ./bin
	$(GO) build -o bin/ ./cmd/...

test: ## Run the full test suite
	$(GO) test $(PKGS) -count=1 -timeout 15m

test-short: ## Skip the slowest chaos tests
	$(GO) test $(PKGS) -short -count=1 -timeout 10m

race: ## Full suite under the race detector (needs cgo / a C compiler)
	$(GO) test $(PKGS) -race -count=1 -timeout 25m

cover: ## Test coverage report
	$(GO) test $(PKGS) -short -count=1 -coverprofile=coverage.out
	$(GO) tool cover -func=coverage.out | tail -n 1

fmt: ## Format all code
	gofmt -w cmd internal

fmt-check: ## Fail if any file needs formatting
	@test -z "$$(gofmt -l cmd internal)" || (echo "needs gofmt:"; gofmt -l cmd internal; exit 1)

vet: ## go vet
	$(GO) vet $(PKGS)

check: fmt-check vet ## Static checks

stress: ## Repeat the timing-sensitive packages to shake out flakiness
	$(GO) test ./internal/raft ./internal/kv ./internal/shardkv -race -count=5 -timeout 60m

demo: ## Run the in-process demo (failover, partition, snapshots, shard migration)
	$(GO) run ./cmd/raftkv-demo all

cluster: build ## Start a local 3-node KV cluster (Ctrl-C stops it)
	./scripts/local-cluster.sh

docker: ## Build the container image
	docker build -t raftkv:latest .

clean:
	rm -rf bin coverage.out
