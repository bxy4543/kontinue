# Working on Kontinue

Kontinue is in development. Maintain one current schema, protocol, SDK surface and configuration format. Remove obsolete readers, aliases, migrations and mixed-version branches when changing a contract. Update producers, consumers, deployment files, examples, both documentation languages and rejection tests together. Never reset an existing database automatically.

Preserve recovery of current writes after interruption, idempotency, tenant boundaries, execution fencing, credential rotation and platform capability checks. Test failure paths alongside success. Use shared fixtures in `pkg/protocol/testdata` for Go and Rust wire changes.

## Code conventions

- Use English identifiers and comments. Explain ownership, concurrency and failure invariants. Split modules by responsibility and remove unused code.
- In Go, pass context first, wrap actionable errors, use keyed literals and structured service logging. Keep release builds free of CGo.
- In Rust, propagate fallible operations, own file descriptors with RAII and document the preconditions for each unsafe operation. Test Linux paths on Linux.
- Use typed Python public methods and snake_case. Keep TypeScript strict and use camelCase. Keep SDK request fields aligned with the HTTP contract.
- Quote shell substitutions and propagate failures. Keep Helm defaults, development manifests and CLI options consistent.
- Keep credentials, injected environment values and signed URLs out of logs and test reports.

## Verification

Follow [the development guide](docs/DEVELOPMENT_STANDARDS.md). Run `make fmt` and `make verify` before handing off changes. Use `make test-integration` with fresh disposable stores for persistence changes. Run `make build-linux-go` and `make test-e2e` on a dedicated Kind deployment for runtime changes. Recovery drills deliberately interrupt services. Check the cluster and kubeconfig before running them.

Report which checks ran, failures and environmental limits. Record benchmark workload, concurrency, failures and hardware with latency measurements.
