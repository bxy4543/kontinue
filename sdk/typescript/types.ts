export class APIError extends Error {
  readonly status: number
  readonly code: string
  readonly detail: string

  constructor(status: number, code: string, detail: string) {
    super(`kontinue API ${status} ${code}: ${detail}`)
    this.name = "APIError"
    this.status = status
    this.code = code
    this.detail = detail
  }
}

export class CommandExitError extends Error {
  readonly result: CommandResult

  constructor(result: CommandResult) {
    super(`command exited with code ${result.exitCode}`)
    this.name = "CommandExitError"
    this.result = result
  }
}

export type EgressPolicy = {
  allow: Array<{ cidr: string; protocol: "tcp" | "udp"; ports: number[] }>
  deny?: string[]
}

export type SandboxInfo = {
  egressPolicy?: EgressPolicy
  sandboxId: string
  templateId?: string
  activeSnapshotId?: string
  restoreMode?: "memory" | "filesystem-only" | "cold"
  baseImage?: string
  tier?: string
  state: string
  executionId?: number
  lifecycleId?: string
  idleTimeoutSeconds?: number
  cpuMillis?: number
  memoryBytes?: number
  allowFilesystemOnlyFallback?: boolean
  accessToken?: string
  metadata?: Record<string, string>
  volumes?: Array<{ volumeId: string; mountPath: string; readOnly?: boolean }>
  [key: string]: unknown
}

export type ClientOptions = {
  baseUrl?: string
  gatewayUrl?: string
  tenantToken?: string
  fetch?: typeof globalThis.fetch
  retries?: number
  timeoutMs?: number
  webSocket?: WebSocketConstructor
}

export type WebSocketLike = {
  readonly readyState: number
  binaryType: string
  onopen: (() => void) | null
  onmessage: ((event: { data: unknown }) => void) | null
  onerror: (() => void) | null
  onclose: (() => void) | null
  send(data: string | ArrayBuffer | Uint8Array): void
  close(code?: number, reason?: string): void
}

export type WebSocketConstructor = new (url: string, protocols?: string | string[]) => WebSocketLike

export type SandboxCreateOptions = {
  egressPolicy?: EgressPolicy
  sandboxId?: string
  templateId?: string
  snapshotId?: string
  baseImage?: string
  tier?: string
  idleTimeoutSeconds?: number
  envVars?: Record<string, string>
  metadata?: Record<string, string>
  cpuMillis?: number
  memoryBytes?: number
  allowFilesystemOnlyFallback?: boolean
  volumes?: Array<{ volumeId: string; mountPath: string; readOnly?: boolean }>
}

export type CommandResult = {
  pid: number
  stdout: string
  stderr: string
  exitCode: number
  error?: string
  timedOut?: boolean
  durationMs?: number
}

export type ProcessInfo = {
  pid: number
  command: string[]
  startedAtUnixMs: number
  running: boolean
  exitCode?: number
  timedOut?: boolean
}

export type FileInfo = {
  path: string
  isDir: boolean
  isFile: boolean
  size: number
  modifiedAtUnixMs?: number
}

export type FileEntry = {
  name: string
  path: string
  isDir: boolean
  isFile: boolean
  size: number
}

export type Webhook = {
  webhookId: string
  url: string
  events?: string[]
  secret?: string
  createdAt: string
  updatedAt: string
}

export type DashboardSummary = {
  generatedAt: string
  sandboxCounts: Record<string, number>
  sandboxes: SandboxInfo[]
  templates: unknown[]
  volumes: unknown[]
}

export type TemplateBuildOptions = {
  name?: string
  baseImage?: string
  warmupScript?: string
  tier?: string
  pinInL1Tmpfs?: boolean
}

export type TemplateCreateOptions = TemplateBuildOptions & {
  templateId?: string
  baseImage: string
}

export type TemplateInfo = {
  templateId: string
  name: string
  baseImage: string
  tier: string
  version: number
  tags?: Record<string, string>
  pinInL1Tmpfs: boolean
  phase: string
  goldenSnapshotId?: string
  createdAt: string
  updatedAt: string
}

export type VolumeCreateOptions = {
  volumeId?: string
  name?: string
  metadata?: Record<string, string>
}

export type VolumeInfo = VolumeCreateOptions & {
  volumeId: string
  createdAt: string
  updatedAt: string
}
