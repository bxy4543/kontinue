import assert from "node:assert/strict"
import test from "node:test"
import { Client } from "./index.ts"

test("resource requests use current field names and base64 file bytes", async () => {
  const calls = []
  const client = new Client({
    baseUrl: "https://api.example",
    gatewayUrl: "https://gateway.example",
    tenantToken: "fixture",
    fetch: async (url, init) => {
      calls.push([url, JSON.parse(init.body)])
      return Response.json({ sandboxId: "box", accessToken: "fixture" })
    },
  })
  const sandbox = await client.sandboxes.create("tpl", { idleTimeoutSeconds: 30 })
  await sandbox.files.write("/tmp/data", Uint8Array.of(0, 1, 254, 255), { mode: 0o600 })
  assert.deepEqual(calls, [
    ["https://api.example/v1/sandboxes", { templateId: "tpl", idleTimeoutSeconds: 30 }],
    ["https://gateway.example/v1/files", { path: "/tmp/data", content: "AAH+/w==", mode: 0o600 }],
  ])
})

test("template and volume resources send their HTTP options", async () => {
  const calls = []
  const client = new Client({
    baseUrl: "https://api.example",
    fetch: async (url, init) => {
      calls.push([url, JSON.parse(init.body)])
      return Response.json({})
    },
  })
  await client.templates.create({ baseImage: "guest", pinInL1Tmpfs: true })
  await client.volumes.create({ volumeId: "vol" })
  assert.deepEqual(calls, [
    ["https://api.example/v1/templates", { baseImage: "guest", pinInL1Tmpfs: true }],
    ["https://api.example/v1/volumes", { volumeId: "vol" }],
  ])
})
