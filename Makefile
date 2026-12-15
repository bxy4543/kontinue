SHELL := /bin/bash
BIN_DIR := $(CURDIR)/bin
GO := go
CARGO := $(shell if [ -x "$(CURDIR)/.toolchain/cargo/bin/cargo" ]; then echo "$(CURDIR)/.toolchain/cargo/bin/cargo"; else echo "cargo"; fi)
ifneq ($(wildcard .gopath),)
export GOPATH := $(CURDIR)/.gopath
export GOCACHE := $(CURDIR)/.gocache
endif
ifneq ($(wildcard .toolchain/cargo/bin/cargo),)
export RUSTUP_HOME := $(CURDIR)/.toolchain/rustup
export CARGO_HOME := $(CURDIR)/.toolchain/cargo
export PATH := $(CURDIR)/.toolchain/cargo/bin:$(PATH)
endif
CLUSTER_NAME ?= kontinue-dev
export CLUSTER_NAME

GO_BINARIES := kontinue-apiserver kontinue-gateway kontinued kontinue-cri-shim ktctl
RUST_BINARIES := ktd kontinue-runsc kontinue-arena-helper kontinue-carrier

.PHONY: all build build-go build-rust build-linux-go test test-go test-rust clean kind-up kind-deploy kind-e2e kind-down kind-cilium kind-drain kind-bench kind-bench-quick bench-overflow bench-warm bench-cold bench-sustained

all: build

build: build-go build-rust

build-go:
	@mkdir -p $(BIN_DIR)
	@set -e; for bin in $(GO_BINARIES); do \
		echo "[Go] Building $$bin..."; \
		CGO_ENABLED=0 $(GO) build -trimpath -o $(BIN_DIR)/$$bin ./cmd/$$bin; \
	done

build-rust:
	@mkdir -p $(BIN_DIR)
	@echo "[Rust] Building workspace release binaries..."
	@$(CARGO) build --locked --release --workspace --target-dir $(CURDIR)/target
	@set -e; for bin in $(RUST_BINARIES); do \
		cp $(CURDIR)/target/release/$$bin $(BIN_DIR)/$$bin; \
	done

build-linux-go:
	@mkdir -p $(BIN_DIR)/linux-amd64 $(BIN_DIR)/linux-arm64
	@set -e; for bin in $(GO_BINARIES); do \
		echo "[Go] Cross-compiling $$bin (linux/amd64 & linux/arm64)..."; \
		CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -o $(BIN_DIR)/linux-amd64/$$bin ./cmd/$$bin; \
		CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(GO) build -trimpath -o $(BIN_DIR)/linux-arm64/$$bin ./cmd/$$bin; \
	done

.PHONY: fmt lint verify test-sdk test-integration test-e2e

fmt:
	./hack/style.sh write
	$(CARGO) fmt --all
	npm --prefix sdk/typescript run fmt

lint:
	./hack/style.sh check
	$(GO) vet ./...
	staticcheck ./...
	$(CARGO) fmt --all -- --check
	$(CARGO) clippy --locked --workspace --all-targets -- -D warnings -D clippy::undocumented_unsafe_blocks
	npm --prefix sdk/typescript run lint
	python3 hack/check-manifests.py

verify: lint test

test: test-go test-rust test-sdk

test-go: build-rust
	env -u KONTINUE_TEST_POSTGRES -u KONTINUE_TEST_REDIS ./hack/test-go.sh

test-rust:
ifeq ($(shell uname -s),Linux)
	docker build --target tests -f build/Dockerfile.rust-linux .
else
	$(CARGO) test --locked --workspace
endif

test-sdk:
	python3 -m unittest discover -s sdk/python
	PYTHONPATH=sdk/python python3 -m unittest discover -s examples/trl_sql_agent
	python3 -m unittest discover -s benchmark
	python3 -m unittest discover -s benchmark/handoff
	npm --prefix sdk/typescript test

# These packages share webhook queues. Use fresh stores for each run.
test-integration: build-rust
	@: "$${KONTINUE_TEST_POSTGRES:?set a disposable PostgreSQL DSN}" "$${KONTINUE_TEST_REDIS:?set a disposable Redis URL}"
	./hack/test-go.sh -count=1 -p 1

test-e2e: kind-e2e

clean:
	rm -rf $(BIN_DIR) target coverage.txt

kind-up:
	./hack/deploy-kind.sh

kind-deploy:
	./hack/deploy-kind.sh

kind-e2e:
	./hack/e2e-kind-test.sh

kind-down:
	kind delete cluster --name "$(CLUSTER_NAME)"

kind-cilium:
	./hack/setup-kind-cilium.sh

kind-drain:
	python3 ./hack/kind-bench.py --drain-only

kind-bench:
	@mkdir -p tmp
	python3 ./hack/kind-bench.py

kind-bench-quick:
	@mkdir -p tmp
	python3 ./hack/kind-bench.py --quick

bench-overflow:
	@mkdir -p tmp
	BENCH_MODE=$${BENCH_MODE:-overflow} python3 ./hack/benchmark_overflow.py

bench-warm:
	@mkdir -p tmp
	BENCH_MODE=warm-only python3 ./hack/benchmark_overflow.py

bench-cold:
	@mkdir -p tmp
	BENCH_MODE=startup BENCH_EMPTY_POOL=1 BENCH_SANDBOXES=$${BENCH_SANDBOXES:-8} BENCH_CONCURRENCY=$${BENCH_CONCURRENCY:-4} python3 ./hack/benchmark_overflow.py

bench-sustained:
	@mkdir -p tmp
	BENCH_MODE=sustained-qps BENCH_CONCURRENCY=$${BENCH_CONCURRENCY:-4} BENCH_DURATION_SEC=$${BENCH_DURATION_SEC:-6} python3 ./hack/benchmark_overflow.py

.PHONY: generate-crds
generate-crds:
	$(GO) run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.20.1 object crd paths=./pkg/apis/kontinue/v1alpha1 output:crd:dir=deploy/production/crds
