import { type SandboxInfo, type ClientOptions, type SandboxCreateOptions } from "./types.ts"
import { Client } from "./client.ts"
import { Commands } from "./commands.ts"
import { Filesystem } from "./files.ts"
import { Pty } from "./pty.ts"

export function normalizeCreateOptions(
  templateOrOptions?: string | SandboxCreateOptions,
  options: SandboxCreateOptions = {},
): SandboxCreateOptions {
  return typeof templateOrOptions === "string"
    ? { ...options, templateId: templateOrOptions }
    : { ...templateOrOptions, ...options }
}

export class Sandbox {
  readonly commands: Commands
  readonly files: Filesystem
  readonly pty: Pty
  readonly client: Client
  private info: SandboxInfo

  constructor(client: Client, info: SandboxInfo) {
    this.client = client
    this.info = info
    this.commands = new Commands(client, this)
    this.files = new Filesystem(client, this)
    this.pty = new Pty(client, this)
  }

  get sandboxId() {
    return this.info.sandboxId
  }
  get sandboxDomain() {
    return this.getHost(49983)
  }
  get accessToken() {
    return this.info.accessToken ?? ""
  }
  get state() {
    return this.info.state
  }
  get templateId() {
    return this.info.templateId
  }
  get metadata() {
    return this.info.metadata
  }
  get infoSnapshot() {
    return { ...this.info }
  }

  static async create(
    templateOrOptions?: string | SandboxCreateOptions,
    options: SandboxCreateOptions & { clientOptions?: ClientOptions } = {},
  ): Promise<Sandbox> {
    const client = options.clientOptions ? new Client(options.clientOptions) : new Client()
    const { clientOptions: _clientOptions, ...createOptions } = options
    const info = await client.createSandbox(
      normalizeCreateOptions(templateOrOptions, createOptions),
    )
    return new Sandbox(client, info)
  }

  static async connect(sandboxId: string, options: ClientOptions = {}): Promise<Sandbox> {
    const client = new Client(options)
    const info = await client.connect(sandboxId)
    return new Sandbox(client, info)
  }

  static async list(
    options: ClientOptions & {
      state?: string
      templateId?: string
      cursor?: string
      limit?: number
    } = {},
  ): Promise<{ sandboxes: Sandbox[]; nextCursor: string }> {
    const { state, templateId, cursor, limit, ...clientOptions } = options
    const client = new Client(clientOptions)
    const page = await client.listSandboxes({ state, templateId, cursor, limit })
    return {
      sandboxes: page.sandboxes.map((info) => new Sandbox(client, info)),
      nextCursor: page.nextCursor,
    }
  }

  async connect(): Promise<this> {
    const next = await this.client.connect(this.sandboxId)
    this.info = { ...this.info, ...next, accessToken: next.accessToken ?? this.accessToken }
    return this
  }

  async getInfo(): Promise<SandboxInfo> {
    const next = await this.client.request<SandboxInfo>(
      "GET",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}`,
    )
    this.info = { ...this.info, ...next, accessToken: next.accessToken ?? this.accessToken }
    return this.infoSnapshot
  }

  async kill(): Promise<void> {
    await this.client.deleteSandbox(this.sandboxId)
  }

  async setTimeout(timeoutMs: number): Promise<void> {
    const next = await this.client.setSandboxTimeout(this.sandboxId, timeoutMs)
    this.info = { ...this.info, ...next, accessToken: next.accessToken ?? this.accessToken }
  }

  async pause(): Promise<void> {
    await this.client.suspend(this.sandboxId)
  }

  async resume(): Promise<this> {
    const next = await this.client.resume(this.sandboxId)
    this.info = { ...this.info, ...next, accessToken: next.accessToken ?? this.accessToken }
    return this
  }

  getHost(port = 49983): string {
    const base = this.client.gatewayUrl
    const parsed = new URL(base)
    const domain = parsed.hostname
    if (domain !== "127.0.0.1" && domain !== "localhost") {
      parsed.hostname = `${port}-${this.sandboxId}.${domain}`
      return parsed.toString().replace(/\/$/, "")
    }
    return `${base}/${port}-${encodeURIComponent(this.sandboxId)}`
  }
}
