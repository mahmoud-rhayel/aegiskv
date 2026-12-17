# AegisKV developer tasks. `make help` lists them.

SHELL        := /bin/bash
.SHELLFLAGS  := -eu -o pipefail -c
.DEFAULT_GOAL := help

VERSION      ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
GO           ?= go
BIN          := bin
LDFLAGS      := -s -w -X main.version=$(VERSION)
COMPOSE      ?= docker compose
IMAGE        ?= aegiskv:$(or $(AEGIS_VERSION),1.0.0)
GOBIN_TOOLS  := $(shell $(GO) env GOPATH)/bin

# Pinned tool versions (installed on demand by `make tools`).
STATICCHECK_VERSION ?= v0.8.2
GOSEC_VERSION       ?= v2.30.0
GOVULNCHECK_VERSION ?= v1.11.0

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_-]+:.*?## / {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# ------------------------------------------------------------------ build

.PHONY: build
build: ## Build aegiskv and aegisctl into ./bin
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN)/ ./cmd/aegiskv ./cmd/aegisctl

.PHONY: proto
proto: ## Regenerate gRPC/Protobuf code (needs protoc, protoc-gen-go, protoc-gen-go-grpc)
	protoc -I proto --go_out=gen --go_opt=paths=source_relative \
		--go-grpc_out=gen --go-grpc_opt=paths=source_relative proto/aegis/v1/*.proto

# ------------------------------------------------------------------ quality

.PHONY: test
test: ## Run all Go tests with the race detector
	$(GO) test -race -count=1 ./...

.PHONY: cover
cover: ## Run tests with coverage and print the total
	$(GO) test -race -count=1 -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -1

.PHONY: lint
lint: ## gofmt, go vet and staticcheck
	@test -z "$$(gofmt -l .)" || { gofmt -l .; echo "gofmt: files above need formatting"; exit 1; }
	$(GO) vet ./...
	$(GOBIN_TOOLS)/staticcheck ./...

.PHONY: sec
sec: ## gosec and govulncheck
	$(GOBIN_TOOLS)/gosec -quiet -exclude-generated ./...
	$(GOBIN_TOOLS)/govulncheck ./...

.PHONY: tools
tools: ## Install staticcheck, gosec and govulncheck
	$(GO) install honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION)
	$(GO) install github.com/securego/gosec/v2/cmd/gosec@$(GOSEC_VERSION)
	$(GO) install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

.PHONY: check
check: lint test sec web-check ## Everything CI runs

# ------------------------------------------------------------------ dashboard

.PHONY: web-install
web-install:
	cd web && npm ci

.PHONY: web-check
web-check: web-install ## Lint, type-check, test and build the dashboard
	cd web && npm run lint && npm run typecheck && npm test && npm run build

.PHONY: web-dev
web-dev: web-install ## Dashboard dev server (simulation mode) on :5173
	cd web && npm run dev

.PHONY: pages
pages: web-install ## Build the GitHub Pages (simulation-only) dashboard into web/dist
	cd web && npm run build:pages

# ------------------------------------------------------------------ credentials

.PHONY: certs
certs: build ## Generate a local development PKI, tokens and keyring into ./certs
	$(BIN)/aegisctl certs init --out=certs --if-missing

.PHONY: creds
creds: ## Copy the Docker cluster's admin credentials to ./certs/admin and show the Grafana password
	@mkdir -p certs/admin && chmod 700 certs certs/admin
	@id=$$(docker create -v aegiskv_secrets:/secrets:ro $(IMAGE)); \
	  trap 'docker rm $$id >/dev/null' EXIT; \
	  docker cp -q $$id:/secrets/admin/. certs/admin/; \
	  echo "Admin client certificate and tokens copied to certs/admin (gitignored)."; \
	  echo "Host CLI:  ./bin/aegisctl status        (run 'make build' first)"; \
	  printf "Grafana:   http://localhost:3001  user admin  password "; \
	  docker cp -q $$id:/secrets/grafana/admin_password - | tar -xO; echo

# ------------------------------------------------------------------ docker

.PHONY: up
up: ## Build and start the 5-node mTLS cluster, dashboard, Prometheus and Grafana
	$(COMPOSE) up --build -d
	@echo "Dashboard http://localhost:3000   Grafana http://localhost:3001   Prometheus http://localhost:9090"

.PHONY: down
down: ## Stop the stack (keeps data and credentials)
	$(COMPOSE) down

.PHONY: nuke
nuke: ## Stop the stack and delete its volumes (data, credentials, metrics)
	$(COMPOSE) down -v

.PHONY: status
status: ## Cluster status from inside the Docker network
	$(COMPOSE) run --rm -T cli status

.PHONY: bench
bench: ## Benchmark the Docker cluster (override with ARGS="--read-ratio 0.9 -c 64")
	$(COMPOSE) run --rm -T cli bench $(ARGS)

.PHONY: clean
clean: ## Remove build outputs
	rm -rf $(BIN) web/dist coverage.out
