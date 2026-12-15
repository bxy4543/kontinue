import assert from "node:assert/strict"
import test from "node:test"
import { Client, Sandbox } from "./index.ts"

test("streaming reports command timeout", async () => {
  const client = new Client({
    fetch: async (url) =>
      new Response(
        JSON.stringify(
          url.endsWith("/exec")
            ? { pid: 1, exitCode: 0 }
            : { type: "exit", exitCode: 124, timedOut: true },
        ),
      ),
  })
  const box = new Sandbox(client, { sandboxId: "box", accessToken: "token" })
  const result = await box.commands.run("sleep 1", { onStdout() {}, raiseOnError: false })
  assert.equal(result.timedOut, true)
  assert.equal(result.exitCode, 124)
})
