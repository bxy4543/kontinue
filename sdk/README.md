# Kontinue SDK

Use a Kontinue client to manage sandboxes, templates, and volumes. Python and TypeScript also provide standalone sandbox helpers.

## Go

Create a client with `sdk.NewClient(sdk.ClientOptions{})`. Access resources through `client.Sandboxes()`, `client.Templates()`, and `client.Volumes()`. Pass a single `sdk.SandboxCreateOptions` to `client.Sandboxes().Create(ctx, options)`.

## Python

Add `sdk/python` to `PYTHONPATH` when running from a checkout. Python methods use snake_case, including `client.templates.create(base_image=image, pin_in_l1_tmpfs=True)`.

```python
from kontinue import Sandbox

with Sandbox.create("template-id", idle_timeout_seconds=300) as sandbox:
    result = sandbox.commands.run("python -c 'print(42)'")
    sandbox.files.write("/tmp/result.txt", result.stdout)
```

Use `AsyncSandbox` for asyncio. A `Client` exposes `client.sandboxes`, `client.volumes`, and `client.templates`.

## TypeScript

Run this example from `sdk/typescript` with Node.js 26. The private workspace package exports its TypeScript source.

```ts
import { Sandbox } from "@kontinue/sdk"

const sandbox = await Sandbox.create("template-id", { idleTimeoutSeconds: 300 })
try {
  const result = await sandbox.commands.run("printf 42")
  await sandbox.files.write("/tmp/result.txt", result.stdout)
} finally {
  await sandbox.kill()
}
```

A `Client` exposes `client.sandboxes`, `client.volumes`, and `client.templates`.

## Configuration

Lifecycle requests use the API endpoint and guest commands and files use the Gateway endpoint. All three SDKs accept explicit URLs and tokens. Environment defaults are `KONTINUE_API_URL`, `KONTINUE_GATEWAY_URL`, and `KONTINUE_TENANT_TOKEN`.

The resource SDK sends `X-Kontinue-Sandbox-ID` and `X-Kontinue-Token` to the Gateway for guest operations. File transfer supports text and bytes, directory operations, metadata, signed upload URLs, and signed download URLs. Command callbacks consume the existing NDJSON process log stream.

Interactive PTY sessions use `sandbox.pty.create()` with `sendInput`, `resize`, `wait`, `kill`, and `connect(pid)`. PTY sessions emit natural process exit codes and survive temporary WebSocket disconnects. Browser WebSocket clients authenticate through the `kontinue-auth` WebSocket subprotocol, while Python and Go clients send the sandbox headers directly.

## Retries and fork volumes

Create and fork calls generate a fresh `Idempotency-Key` per operation and reuse it on retries. To retry across calls, pass the same key and options to Go's `CreateSandboxWithKey` or `ForkWithKey`, Python's `create_sandbox` or `fork` with `idempotency_key=`, or TypeScript's `createSandbox(options, key)` or `fork(id, options, key)`. The clients also retry GET requests. Writes without an idempotency key are sent once.

Omit a fork child's `volumes` to inherit the parent's mounts. Pass an empty array (a non-nil empty slice in Go) to detach all mounts, or supply a replacement list.

## Local previews and timeouts

With a Gateway at `http://127.0.0.1:18080` or `http://localhost:18080`, the SDK's host helper returns a URL such as `http://localhost:18080/8088-sbx-1`. Append the application path and send `X-Kontinue-Token`. The Gateway removes the local routing prefix before forwarding the request.

A command that reaches its time limit returns exit code 124 and sets `timedOut` (Python `timed_out`), including when output callbacks are enabled. A command terminated by a Unix signal reports 128 plus the signal number.

Template warmup has a 120-second guest budget. Set the caller's HTTP timeout long enough for provisioning, warmup and capture. For example, use `Client(timeout=240)` in Python or set the Go SDK client's `HTTPClient.Timeout` to `4 * time.Minute`. Shorter caller deadlines still cancel the request.
