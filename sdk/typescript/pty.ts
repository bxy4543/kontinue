import { type ClientOptions, type WebSocketLike } from "./types.ts"
import { type Client } from "./client.ts"
import { type Sandbox } from "./sandbox.ts"
import { encodeBase64 } from "./encoding.ts"

export type PtyCreateOptions = {
  env?: Record<string, string>
  cmd?: string
  args?: string[]
  command?: string
  cwd?: string
  cols?: number
  rows?: number
  timeoutMs?: number
  onData?: (data: string | Uint8Array) => void
  onExit?: (exitCode?: number) => void
}

function base64Url(value: string): string {
  return encodeBase64(new TextEncoder().encode(value))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "")
}

function ptyWebSocketURL(
  baseUrl: string,
  sandboxId: string,
  accessToken: string,
  options: PtyCreateOptions,
  pid?: number,
): { url: string; protocols: string[] } {
  const url = new URL("/v1/pty", baseUrl)
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:"
  if (pid !== undefined) {
    url.searchParams.set("pid", String(pid))
  } else {
    const command = options.command
      ? { cmd: "/bin/sh", args: ["-c", options.command] }
      : { cmd: options.cmd ?? "/bin/sh", args: options.args ?? [] }
    url.searchParams.set("cmd", command.cmd)
    url.searchParams.set("args", JSON.stringify(command.args))
    url.searchParams.set("cols", String(options.cols ?? 80))
    url.searchParams.set("rows", String(options.rows ?? 24))
    if (options.cwd) url.searchParams.set("cwd", options.cwd)
    if (options.env) url.searchParams.set("envs", JSON.stringify(options.env))
    if (options.timeoutMs !== undefined)
      url.searchParams.set("timeoutMs", String(options.timeoutMs))
  }
  const authProtocol = `kontinue-auth.${base64Url(sandboxId)}.${base64Url(accessToken)}`
  return { url: url.toString(), protocols: [authProtocol, "kontinue"] }
}

export class PtySession {
  pid: number
  private readonly socket: WebSocketLike
  private readonly options: PtyCreateOptions
  private readyResolve!: (pid: number) => void
  private readyReject!: (error: Error) => void
  private readonly readyPromise: Promise<number>
  private readonly closedPromise: Promise<number | undefined>
  private closedResolve!: (exitCode?: number) => void
  private sawReady = false
  private closed = false
  private exitNotified = false
  private exitCode?: number

  constructor(socket: WebSocketLike, options: PtyCreateOptions = {}) {
    this.socket = socket
    this.options = options
    this.pid = 0
    this.readyPromise = new Promise((resolve, reject) => {
      this.readyResolve = resolve
      this.readyReject = reject
    })
    this.closedPromise = new Promise((resolve) => {
      this.closedResolve = resolve
    })
    socket.binaryType = "arraybuffer"
    socket.onmessage = (event) => {
      void this.handleMessage(event.data)
    }
    socket.onerror = () => {
      const error = new Error("PTY WebSocket failed")
      if (!this.sawReady) this.readyReject(error)
    }
    socket.onclose = () => {
      if (!this.closed) {
        this.closed = true
        this.closedResolve(this.exitCode)
        this.notifyExit()
      }
    }
  }

  get ready(): Promise<number> {
    return this.readyPromise
  }

  get done(): Promise<number | undefined> {
    return this.closedPromise
  }

  get isClosed(): boolean {
    return this.closed
  }

  async wait(): Promise<number | undefined> {
    return this.done
  }

  sendInput(data: string | Uint8Array): void {
    this.socket.send(data)
  }

  resize(cols: number, rows: number): void {
    this.socket.send(JSON.stringify({ type: "resize", cols, rows }))
  }

  kill(): void {
    this.socket.send(JSON.stringify({ type: "kill" }))
    this.socket.close(1000, "killed")
  }

  close(): void {
    this.socket.close(1000, "closed")
  }

  private async handleMessage(raw: unknown): Promise<void> {
    const data =
      raw instanceof ArrayBuffer
        ? new Uint8Array(raw)
        : raw instanceof Uint8Array
          ? raw
          : raw instanceof Blob
            ? new Uint8Array(await raw.arrayBuffer())
            : String(raw)
    const text = typeof data === "string" ? data : new TextDecoder().decode(data)
    if (typeof data === "string" || text.startsWith("{")) {
      try {
        const message = JSON.parse(text) as { type?: string; pid?: number; exitCode?: number }
        if (message.type === "ready" && message.pid) {
          this.sawReady = true
          this.pid = message.pid
          this.readyResolve(message.pid)
          return
        }
        if (message.type === "exit") {
          this.exitCode = message.exitCode
          this.notifyExit()
          return
        }
      } catch {
        // Terminal output is allowed to contain arbitrary text.
      }
    }
    this.options.onData?.(data)
  }

  private notifyExit(): void {
    if (this.exitNotified) return
    this.exitNotified = true
    this.options.onExit?.(this.exitCode)
  }
}

export class Pty {
  private readonly sessions = new Map<number, PtySession>()
  private readonly client: Client
  private readonly sandbox: Sandbox

  constructor(client: Client, sandbox: Sandbox) {
    this.client = client
    this.sandbox = sandbox
  }

  async create(options: PtyCreateOptions = {}): Promise<PtySession> {
    return this.open(options)
  }

  private async open(options: PtyCreateOptions, pid?: number): Promise<PtySession> {
    if (!this.client.webSocket)
      throw new Error(
        "PTY requires a WebSocket implementation in ClientOptions.webSocket or globalThis.WebSocket",
      )
    const connection = ptyWebSocketURL(
      this.client.gatewayUrl,
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      options,
      pid,
    )
    const socket = new this.client.webSocket(connection.url, connection.protocols)
    const session = new PtySession(socket, options)
    const socketError = socket.onerror
    await new Promise<void>((resolve, reject) => {
      socket.onopen = () => resolve()
      socket.onerror = () => {
        socketError?.()
        reject(new Error("PTY WebSocket failed to open"))
      }
    })
    const sessionPid = await session.ready
    this.sessions.set(sessionPid, session)
    return session
  }

  async run(command: string, options: PtyCreateOptions = {}): Promise<PtySession> {
    return this.create({ ...options, command })
  }

  async connect(pid: number, options: PtyCreateOptions = {}): Promise<PtySession> {
    const session = this.sessions.get(pid)
    if (session && !session.isClosed) return session
    return this.open(options, pid)
  }

  async sendInput(pid: number, data: string | Uint8Array): Promise<void> {
    const session = await this.connect(pid)
    session.sendInput(data)
  }

  async resize(pid: number, size: { cols: number; rows: number }): Promise<void> {
    const session = await this.connect(pid)
    session.resize(size.cols, size.rows)
  }

  async kill(pid: number): Promise<void> {
    const session = await this.connect(pid)
    session.kill()
    this.sessions.delete(pid)
  }
}
