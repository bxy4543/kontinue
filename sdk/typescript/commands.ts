import { CommandExitError, type CommandResult, type ProcessInfo } from "./types.ts"
import { type Client } from "./client.ts"
import { type Sandbox } from "./sandbox.ts"

export type CommandRunOptions = {
  background?: boolean
  cwd?: string
  env?: Record<string, string>
  timeoutMs?: number
  stdin?: string
  onStdout?: (chunk: string) => void
  onStderr?: (chunk: string) => void
  raiseOnError?: boolean
}

export class CommandHandle {
  private readonly commands: Commands
  readonly pid: number

  constructor(commands: Commands, pid: number) {
    this.commands = commands
    this.pid = pid
  }

  async wait(): Promise<CommandResult> {
    const result = await this.commands.wait(this.pid)
    if (result.exitCode !== 0) throw new CommandExitError(result)
    return result
  }

  async kill(): Promise<void> {
    await this.commands.kill(this.pid)
  }
}

export class Commands {
  private readonly client: Client
  private readonly sandbox: Sandbox

  constructor(client: Client, sandbox: Sandbox) {
    this.client = client
    this.sandbox = sandbox
  }

  async run(
    command: string,
    options: CommandRunOptions = {},
  ): Promise<CommandResult | CommandHandle> {
    const streamOutput =
      !options.background && (options.onStdout !== undefined || options.onStderr !== undefined)
    const result = await this.client.sandboxRequest<CommandResult>(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      "POST",
      "/v1/process/exec",
      {
        command: ["/bin/sh", "-c", command],
        workingDir: options.cwd,
        env: options.env,
        stdin: options.stdin,
        timeoutMs: options.timeoutMs,
        background: options.background || streamOutput,
      },
    )
    if (options.background) return new CommandHandle(this, result.pid)
    if (streamOutput) {
      let stdout = ""
      let stderr = ""
      let exitCode = result.exitCode
      let timedOut = result.timedOut
      for await (const event of this.client.sandboxStream(
        this.sandbox.sandboxId,
        this.sandbox.accessToken,
        `/v1/process/logs/stream?pid=${encodeURIComponent(result.pid)}`,
      )) {
        if (event.type === "stdout") {
          const chunk = String(event.data ?? "")
          stdout += chunk
          options.onStdout?.(chunk)
        } else if (event.type === "stderr") {
          const chunk = String(event.data ?? "")
          stderr += chunk
          options.onStderr?.(chunk)
        } else if (event.type === "exit") {
          exitCode = Number(event.exitCode ?? 0)
          timedOut = event.timedOut === true
        }
      }
      const streamedResult = { ...result, stdout, stderr, exitCode, timedOut }
      if ((options.raiseOnError ?? true) && streamedResult.exitCode !== 0)
        throw new CommandExitError(streamedResult)
      return streamedResult
    }
    options.onStdout?.(result.stdout)
    options.onStderr?.(result.stderr)
    if ((options.raiseOnError ?? true) && result.exitCode !== 0) throw new CommandExitError(result)
    return result
  }

  list(): Promise<ProcessInfo[]> {
    return this.client.sandboxRequest<ProcessInfo[]>(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      "GET",
      "/v1/process/list",
    )
  }

  connect(pid: number): CommandHandle {
    return new CommandHandle(this, pid)
  }

  async kill(pid: number): Promise<void> {
    await this.client.sandboxRequest<void>(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      "POST",
      `/v1/process/kill?pid=${encodeURIComponent(pid)}`,
    )
  }

  async wait(pid: number, pollIntervalMs = 100): Promise<CommandResult> {
    for (;;) {
      const result = await this.client.sandboxRequest<CommandResult & { running?: boolean }>(
        this.sandbox.sandboxId,
        this.sandbox.accessToken,
        "GET",
        `/v1/process/logs?pid=${encodeURIComponent(pid)}`,
      )
      if (!result.running) return result
      await new Promise((resolve) => setTimeout(resolve, pollIntervalMs))
    }
  }
}
