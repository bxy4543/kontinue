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
