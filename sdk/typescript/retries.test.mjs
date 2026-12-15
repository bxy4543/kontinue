import assert from "node:assert/strict"
import test from "node:test"
import { Client } from "./index.ts"

test("create and fork use one key per call, unkeyed writes are not replayed", async () => {
  const keys = []
  const client = new Client({
    retries: 1,
    fetch: async (_, init) => {
      keys.push(new Headers(init.headers).get("Idempotency-Key"))
      return new Response("{}", { status: keys.length % 2 ? 503 : 200 })
    },
  })
  await client.createSandbox()
  await client.fork("box")
  assert.ok(keys[0] && keys[2])
  assert.equal(keys[0], keys[1])
  assert.equal(keys[2], keys[3])
  assert.notEqual(keys[0], keys[2])
  await assert.rejects(client.snapshot("box"))
  assert.equal(keys.length, 5)
})
