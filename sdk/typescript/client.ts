import {
  APIError,
  type TemplateBuildOptions,
  type TemplateCreateOptions,
  type TemplateInfo,
  type VolumeCreateOptions,
  type VolumeInfo,
  type SandboxInfo,
  type ClientOptions,
  type WebSocketConstructor,
  type SandboxCreateOptions,
  type Webhook,
  type DashboardSummary,
} from "./types.ts"
import { type Sandbox } from "./sandbox.ts"
import { SandboxResource, VolumeResource, TemplateResource } from "./resources.ts"

type FetchLike = typeof globalThis.fetch

function environment(name: string): string | undefined {
  const runtime = globalThis as typeof globalThis & {
    process?: { env?: Record<string, string | undefined> }
  }
  return runtime.process?.env?.[name]
}

function defaultClientOptions(): Required<
  Pick<ClientOptions, "baseUrl" | "gatewayUrl" | "tenantToken">
> {
  return {
    baseUrl: environment("KONTINUE_API_URL") ?? "http://127.0.0.1:8081",
    gatewayUrl: environment("KONTINUE_GATEWAY_URL") ?? "http://127.0.0.1:8080",
    tenantToken: environment("KONTINUE_TENANT_TOKEN") ?? "",
  }
}

export class Client {
  readonly sandboxes = new SandboxResource(this)
  readonly templates = new TemplateResource(this)
  readonly volumes = new VolumeResource(this)
  readonly baseUrl: string
  readonly gatewayUrl: string
  readonly tenantToken: string
  private readonly requestFetch: FetchLike
  private readonly retries: number
  private readonly timeoutMs?: number
  readonly webSocket?: WebSocketConstructor

  constructor(options: ClientOptions = {}) {
    const defaults = defaultClientOptions()
    this.baseUrl = (options.baseUrl ?? defaults.baseUrl).replace(/\/$/, "")
    this.gatewayUrl = (options.gatewayUrl ?? defaults.gatewayUrl).replace(/\/$/, "")
    this.tenantToken = options.tenantToken ?? defaults.tenantToken
    this.requestFetch = options.fetch ?? globalThis.fetch.bind(globalThis)
    this.retries = options.retries ?? 3
    this.timeoutMs = options.timeoutMs
    const runtime = globalThis as typeof globalThis & { WebSocket?: WebSocketConstructor }
    this.webSocket = options.webSocket ?? runtime.WebSocket
  }

  async request<T>(
    method: string,
    path: string,
    body?: unknown,
    idempotencyKey?: string,
  ): Promise<T> {
    return this.fetchJSON<T>(this.baseUrl, method, path, body, {
      ...(idempotencyKey ? { "Idempotency-Key": idempotencyKey } : {}),
      ...(this.tenantToken ? { Authorization: `Bearer ${this.tenantToken}` } : {}),
    })
  }

  async gatewayRequest<T>(method: string, path: string, body?: unknown): Promise<T> {
    return this.fetchJSON<T>(this.gatewayUrl, method, path, body, {
      ...(this.tenantToken ? { Authorization: `Bearer ${this.tenantToken}` } : {}),
    })
  }

  async sandboxRequest<T>(
    sandboxId: string,
    accessToken: string,
    method: string,
    path: string,
    body?: unknown,
  ): Promise<T> {
    return this.fetchJSON<T>(this.gatewayUrl, method, path, body, {
      "X-Kontinue-Sandbox-ID": sandboxId,
      "X-Kontinue-Token": accessToken,
    })
  }

  async gatewayBytes(method: string, path: string, body?: Uint8Array): Promise<Uint8Array> {
    const response = await this.requestFetch(this.gatewayUrl + path, {
      method,
      headers: {
        ...(this.tenantToken ? { Authorization: `Bearer ${this.tenantToken}` } : {}),
        ...(body ? { "Content-Type": "application/octet-stream" } : {}),
      },
      body: body as BodyInit | undefined,
    })
    const raw = new Uint8Array(await response.arrayBuffer())
    if (!response.ok) throw this.errorFromResponse(response.status, raw)
    return raw
  }

  async sandboxBytes(
    sandboxId: string,
    accessToken: string,
    method: string,
    path: string,
    body?: Uint8Array,
  ): Promise<Uint8Array> {
    const response = await this.requestFetch(this.gatewayUrl + path, {
      method,
      headers: {
        "X-Kontinue-Sandbox-ID": sandboxId,
        "X-Kontinue-Token": accessToken,
        ...(body ? { "Content-Type": "application/octet-stream" } : {}),
      },
      body: body as BodyInit | undefined,
    })
    const raw = new Uint8Array(await response.arrayBuffer())
    if (!response.ok) throw this.errorFromResponse(response.status, raw)
    return raw
  }

  async *sandboxStream(
    sandboxId: string,
    accessToken: string,
    path: string,
  ): AsyncGenerator<Record<string, unknown>> {
    const response = await this.requestFetch(this.gatewayUrl + path, {
      method: "GET",
      headers: { "X-Kontinue-Sandbox-ID": sandboxId, "X-Kontinue-Token": accessToken },
    })
    if (!response.ok) {
      const raw = await response.text()
      throw this.errorFromResponse(response.status, raw)
    }
    if (!response.body) throw new Error("sandbox stream response has no body")
    const reader = response.body.getReader()
    const decoder = new TextDecoder()
    let buffer = ""
    for (;;) {
      const chunk = await reader.read()
      buffer += decoder.decode(chunk.value ?? new Uint8Array(), { stream: !chunk.done })
      const lines = buffer.split("\n")
      buffer = lines.pop() ?? ""
      for (const line of lines) {
        if (line.trim()) yield JSON.parse(line) as Record<string, unknown>
      }
      if (chunk.done) break
    }
    if (buffer.trim()) yield JSON.parse(buffer) as Record<string, unknown>
  }

  private async fetchJSON<T>(
    origin: string,
    method: string,
    path: string,
    body: unknown,
    extraHeaders: Record<string, string>,
  ): Promise<T> {
    const retries = method === "GET" || extraHeaders["Idempotency-Key"] ? this.retries : 0
    const payload = body === undefined ? undefined : JSON.stringify(body)
    for (let attempt = 0; ; attempt += 1) {
      const controller = this.timeoutMs ? new AbortController() : undefined
      const timeout = controller ? setTimeout(() => controller.abort(), this.timeoutMs) : undefined
      try {
        const response = await this.requestFetch(origin + path, {
          method,
          headers: { "Content-Type": "application/json", ...extraHeaders },
          body: payload,
          signal: controller?.signal,
        })
        const raw = await response.text()
        if (response.status >= 500 && attempt < retries) {
          await new Promise((resolve) => setTimeout(resolve, 100 * 2 ** Math.min(attempt, 5)))
          continue
        }
        if (!response.ok) throw this.errorFromResponse(response.status, raw)
        return (raw ? JSON.parse(raw) : undefined) as T
      } finally {
        if (timeout) clearTimeout(timeout)
      }
    }
  }

  private errorFromResponse(status: number, raw: string | Uint8Array): APIError {
    const text = typeof raw === "string" ? raw : new TextDecoder().decode(raw)
    let problem: { code?: string; error?: string } = {}
    try {
      problem = JSON.parse(text)
    } catch {
      /* preserve the response body in detail */
    }
    return new APIError(status, problem.code ?? "", problem.error ?? text)
  }

  createSandbox(
    options: SandboxCreateOptions = {},
    idempotencyKey: string = globalThis.crypto.randomUUID(),
  ) {
    return this.request<SandboxInfo>("POST", "/v1/sandboxes", options, idempotencyKey)
  }
  listSandboxes(
    options: { state?: string; templateId?: string; cursor?: string; limit?: number } = {},
  ) {
    const query = new URLSearchParams()
    for (const [key, value] of Object.entries({
      state: options.state,
      templateId: options.templateId,
      cursor: options.cursor,
      limit: options.limit,
    })) {
      if (value !== undefined && value !== "") query.set(key, String(value))
    }
    if (!query.has("limit")) query.set("limit", "100")
    return this.request<{ sandboxes: SandboxInfo[]; nextCursor: string }>(
      "GET",
      `/v1/sandboxes?${query}`,
    )
  }
  connect(sandboxId: string) {
    return this.request<SandboxInfo>(
      "POST",
      `/v1/sandboxes/${encodeURIComponent(sandboxId)}/connect`,
    )
  }
  suspend(sandboxId: string) {
    return this.request<unknown>("POST", `/v1/sandboxes/${encodeURIComponent(sandboxId)}/suspend`)
  }
  resume(sandboxId: string) {
    return this.request<SandboxInfo>(
      "POST",
      `/v1/sandboxes/${encodeURIComponent(sandboxId)}/resume`,
    )
  }
  snapshot(sandboxId: string) {
    return this.request<unknown>("POST", `/v1/sandboxes/${encodeURIComponent(sandboxId)}/snapshots`)
  }
  deleteSandbox(sandboxId: string) {
    return this.request<void>("DELETE", `/v1/sandboxes/${encodeURIComponent(sandboxId)}`)
  }
  setSandboxTimeout(sandboxId: string, timeoutMs: number) {
    return this.request<SandboxInfo>(
      "POST",
      `/v1/sandboxes/${encodeURIComponent(sandboxId)}/timeout`,
      { idleTimeoutSeconds: Math.max(1, Math.ceil(timeoutMs / 1000)) },
    )
  }
  fork(
    sandboxId: string,
    options: { count?: number; envVars?: Record<string, string>; children?: unknown[] } = {},
    idempotencyKey: string = globalThis.crypto.randomUUID(),
  ) {
    return this.request<unknown[]>(
      "POST",
      `/v1/sandboxes/${encodeURIComponent(sandboxId)}/fork`,
      options,
      idempotencyKey,
    )
  }
  signedFileUrl(
    sandboxId: string,
    options: {
      path: string
      operation: "read" | "write"
      expiresInSeconds?: number
    },
  ) {
    return this.request<{
      url: string
      path: string
      operation: string
      expiresAtUnixSeconds: number
    }>("POST", `/v1/sandboxes/${encodeURIComponent(sandboxId)}/files/urls`, options)
  }
  createVolume(options: VolumeCreateOptions = {}) {
    return this.request<VolumeInfo>("POST", "/v1/volumes", options)
  }
  listVolumes() {
    return this.request<VolumeInfo[]>("GET", "/v1/volumes")
  }
  listTemplates() {
    return this.request<TemplateInfo[]>("GET", "/v1/templates")
  }
  createTemplate(options: TemplateCreateOptions) {
    return this.request<TemplateInfo>("POST", "/v1/templates", options)
  }
  getTemplate(templateId: string) {
    return this.request<TemplateInfo>("GET", `/v1/templates/${encodeURIComponent(templateId)}`)
  }
  rebuildTemplate(templateId: string, options: TemplateBuildOptions = {}) {
    return this.request<TemplateInfo>(
      "POST",
      `/v1/templates/${encodeURIComponent(templateId)}/builds`,
      options,
    )
  }
  templateBuilds(templateId: string) {
    return this.request<unknown[]>("GET", `/v1/templates/${encodeURIComponent(templateId)}/builds`)
  }
  templateLogs(templateId: string) {
    return this.request<unknown>("GET", `/v1/templates/${encodeURIComponent(templateId)}/logs`)
  }
  tagTemplate(templateId: string, tag: string, snapshotId?: string) {
    return this.request<unknown>("POST", `/v1/templates/${encodeURIComponent(templateId)}/tags`, {
      tag,
      ...(snapshotId ? { snapshotId } : {}),
    })
  }
  deleteTemplate(templateId: string) {
    return this.request<void>("DELETE", `/v1/templates/${encodeURIComponent(templateId)}`)
  }
  createWebhook(options: { url: string; events?: string[]; secret?: string }) {
    return this.request<Webhook>("POST", "/v1/webhooks", options)
  }
  listWebhooks() {
    return this.request<Webhook[]>("GET", "/v1/webhooks")
  }
  getWebhook(webhookId: string) {
    return this.request<Webhook>("GET", `/v1/webhooks/${encodeURIComponent(webhookId)}`)
  }
  deleteWebhook(webhookId: string) {
    return this.request<void>("DELETE", `/v1/webhooks/${encodeURIComponent(webhookId)}`)
  }
  dashboard() {
    return this.request<DashboardSummary>("GET", "/v1/dashboard")
  }
}
