# Kontinue development standards (Rust + Go)

This document defines the language split, safety rules, cross-component contracts, tracing requirements, and test gates for Kontinue.

## Local verification

Development builds use one protocol and storage format. Startup rejects a mismatched database schema digest. Preserve existing data, provision a fresh development database and update services, SDKs and credential files together.

Install Go at the version in go.mod, stable Rust, a C compiler, Python 3.11 or newer, Node.js 26, npm, Helm and Make. Run these commands from the repository root.

```sh
python3 -m venv tmp/checks
. tmp/checks/bin/activate
export PATH="$(go env GOPATH)/bin:$PATH"
./hack/install-checks.sh
make fmt
make verify
make build build-linux-go
```

`make verify` runs lint, manifest checks and `make test`. The cross-language suite builds the Rust binaries first. On Linux it runs ktd inside Docker because the guest daemon changes ownership of /root and switches UID. For each `make test-integration` run, set `KONTINUE_TEST_POSTGRES` and `KONTINUE_TEST_REDIS` to full connection URLs for a fresh disposable database and Redis instance. Packages share a webhook queue and run serially. Use a separate kubeconfig and disposable cluster for `make kind-up` and `make test-e2e`.

The Kind PostgreSQL image uses Alpine 3.24 to keep PostgreSQL 16 and its contrib package available. Before changing the base, run the full image build and check the database major version on both architectures. The benchmark workflow also exercises Kind deployment when its database Dockerfiles or shared image build and deployment scripts change.

---

## 1. Rust and Go split

Control-plane work and ecosystem integration stay in Go. Memory-sensitive, low-GC, and syscall-heavy paths stay in Rust. Do not couple the languages through CGo.

| Component | Language | Path | Why |
| :--- | :--- | :--- | :--- |
| `ktd` (in-sandbox PID 1) | **Rust** | `crates/ktd` | One guest service per sandbox handles commands, files and terminals. Keep Linux system calls in platform modules. |
| `kontinue-runsc` (OCI wrapper) | **Rust** | `crates/kontinue-runsc` | Wraps runsc lifecycle calls and records restore latency and child resource usage. |
| `kontinue-arena-helper` (chunk engine) | **Rust** | `crates/kontinue-arena` | Scans multi-GB `pages.img` files in 2MiB aligned chunks, skips zero pages, and diffs them with SIMD BLAKE3. A Go slice of that size would inflate the heap. |
| `kontinue-cri-shim` | **Go** | `cmd/kontinue-cri-shim` | Uses the upstream `k8s.io/cri-api` gRPC stubs with no protocol drift from Kubelet or containerd. |
| `kontinued` (node daemon) | **Go** | `cmd/kontinued` | CRI slot orchestration, FUSE view lifetime, cross-node gRPC P2P, and Redis heartbeats. |
| `kontinue-apiserver` | **Go** | `cmd/kontinue-apiserver` | `client-go` for Kubelet `/checkpoint` and Carrier replenishment, plus `pgx/v5` and `go-redis/v9`. |
| `kontinue-gateway` and `ktctl` | **Go** | `cmd/kontinue-gateway`, `cmd/ktctl` | HTTP/WebSocket `ReverseProxy`, `singleflight` resume, and multi-endpoint trace waterfalls. |

### Zero-CGo

- Every Go binary builds with `CGO_ENABLED=0`.
- Rust and Go talk only through shared JSON (`SnapshotManifest`), HTTP, gRPC, Unix sockets, or CLI child processes that carry `TRACEPARENT`. No shared pointers.

---

## 2. Coding and memory safety

### 2.1 Rust (`crates/`)

1. Propagate input, file, network and JSON errors with `Result`. Map failures to public status codes at the service boundary.
2. **Audit every `unsafe`.** Limit it to POSIX calls such as `libc::sync`, `libc::sethostname`, and `libc::waitpid`. Each site needs a `// SAFETY:` comment that states the memory and concurrency preconditions.
3. **Fixed-size streaming.** Hash `pages.img` in 2MiB chunks (`BufReader` / `pread`). Do not read a multi-GB image into one buffer.
4. **Constant-time credentials.** Compare `X-Bootstrap-Token` and `X-Kontinue-Token` in constant time. Do not put tokens or injected `EnvVars` into logs or trace attributes.
5. **Cross-platform cfg.** Linux-only features (`cgroup.freeze`, `/proc/net/tcp`, `sethostname`) use `#[cfg(target_os = "linux")]` and a `#[cfg(not(target_os = "linux"))]` stub so `cargo test` runs on macOS.

### 2.2 Go (`cmd/`, `internal/`, `pkg/`)

1. **Context and races.** Network, storage, and lock methods take `ctx context.Context` first. Shared-state changes must pass `go test -race`.
2. **Platform file split.** Linux-only calls (`go-fuse/v2` mounts, `FICLONE`) live in `*_linux.go`, with a portable implementation in `*_other.go`.
3. **Monotonic `ExecutionID` fencing.** Publishing or deleting `kt:route:{sandbox_id}` goes through a Redis Lua script that compares `execution_id`. Do not `DEL` a route that a newer lifecycle owns.

---

## 3. Tracing

1. **W3C `traceparent` is required.**
   - HTTP carries it in the `traceparent` header. Gateway and daemon responses set `X-Trace-ID`.
   - gRPC carries it in metadata.
   - A parent that starts `kontinue-runsc` or `kontinue-arena-helper` sets `TRACEPARENT`.
2. **Span names and attributes.**
   - Name spans `<component>.<operation>` (`gateway.auto_resume`, `apiserver.hydrate_slot`, `arena.chunk_diff`, `ktd.held_init`).
   - Important spans set `sandbox.id`, `snapshot.id`, and `execution.id`. Storage paths set `arena.tier` and `chunk.source`.
3. **`/debug/traces`.**
   - `kontinue-gateway`, `kontinue-apiserver`, `kontinued`, and `ktd` expose `GET /debug/traces` so `ktctl trace` can aggregate a waterfall without an external collector.

---

## 4. Scope limits

- The runtime does not currently support GPU snapshots.
- **Milestone gate.** A milestone is done only when all of these pass:
  1. `make verify`
  2. `make test-integration`
  3. `GOOS=linux` cross-compiles for `GOARCH=arm64` and `GOARCH=amd64`
