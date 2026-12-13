# Kontinue SDK

The public SDKs expose an E2B-compatible sandbox resource model while retaining the existing low-level Kontinue clients.

## Python

```python
from kontinue import Sandbox

with Sandbox.create("template-id", timeout=300) as sandbox:
    result = sandbox.commands.run("python -c 'print(42)'")
    sandbox.files.write("/tmp/result.txt", result.stdout)
```

The Python SDK also exports `AsyncSandbox` and `E2B`. The explicit client exposes `client.Sandbox`, `client.Volume`, and `client.Template`.

## TypeScript

```ts
import { Sandbox } from "kontinue"

const sandbox = await Sandbox.create("template-id", { timeoutMs: 300_000 })
try {
  const result = await sandbox.commands.run("printf 42")
  await sandbox.files.write("/tmp/result.txt", result.stdout)
} finally {
  await sandbox.kill()
}
```

The TypeScript SDK also exports `E2B` and `Client`. `new E2B(options)` exposes `client.Sandbox`, `client.Volume`, and `client.Template`.

## Configuration

Lifecycle requests use the API endpoint and guest commands and files use the Gateway endpoint. Both SDKs accept explicit URLs and tokens. Environment defaults are `KONTINUE_API_URL`, `KONTINUE_GATEWAY_URL`, and `KONTINUE_TENANT_TOKEN`. `E2B_API_URL`, `E2B_GATEWAY_URL`, and `E2B_API_KEY` are accepted as aliases.

The resource SDK sends `X-Kontinue-Sandbox-ID` and `X-Kontinue-Token` to the Gateway for guest operations. File transfer supports text and bytes, directory operations, metadata, signed upload URLs, and signed download URLs. Command callbacks consume the existing NDJSON process log stream.

Interactive PTY sessions use `sandbox.pty.create()` with `sendInput`, `resize`, `wait`, `kill`, and `connect(pid)`. PTY sessions emit natural process exit codes and survive temporary WebSocket disconnects. Browser WebSocket clients authenticate through the `kontinue-auth` WebSocket subprotocol, while Python and Go clients send the sandbox headers directly.

## Retries and fork volumes

Create and fork calls generate a fresh `Idempotency-Key` per operation and reuse it on retries. To retry across calls, pass the same key and options to Go's `CreateSandboxWithKey` or `ForkWithKey`, Python's `create_sandbox` or `fork` with `idempotency_key=`, or TypeScript's `createSandbox(options, key)` or `fork(id, options, key)`. The clients also retry GET requests. Writes without an idempotency key are sent once.

Omit a fork child's `volumes` to inherit the parent's mounts. Pass an empty array (a non-nil empty slice in Go) to detach all mounts, or supply a replacement list.

## Local previews and timeouts

With a Gateway at `http://127.0.0.1:18080` or `http://localhost:18080`, the SDK's host helper returns a URL such as `http://localhost:18080/8088-sbx-1`. Append the application path and send `X-Kontinue-Token`. The Gateway removes the local routing prefix before forwarding the request.

A command that reaches its time limit returns exit code 124 and sets `timedOut` (Python `timed_out`), including when output callbacks are enabled. A command terminated by a Unix signal reports 128 plus the signal number.

Template warmup has a 120-second guest budget. Set the caller's HTTP timeout long enough for provisioning, warmup and capture. For example, use `Client(timeout=240)` in Python or set the Go SDK client's `HTTPClient.Timeout` to `4 * time.Minute`. Shorter caller deadlines still cancel the request.
