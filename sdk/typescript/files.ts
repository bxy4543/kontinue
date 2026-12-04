import { APIError, type FileInfo, type FileEntry } from "./types.ts"
import { type Client } from "./client.ts"
import { type Sandbox } from "./sandbox.ts"
import { encodeBase64 } from "./encoding.ts"

export type FileReadOptions = { format?: "text" | "bytes" }

export class Filesystem {
  private readonly client: Client
  private readonly sandbox: Sandbox

  constructor(client: Client, sandbox: Sandbox) {
    this.client = client
    this.sandbox = sandbox
  }

  async read(path: string, options: FileReadOptions = {}): Promise<string | Uint8Array> {
    const bytes = await this.client.sandboxBytes(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      "GET",
      `/v1/files?path=${encodeURIComponent(path)}`,
    )
    return options.format === "bytes" ? bytes : new TextDecoder().decode(bytes)
  }

  async write(
    path: string,
    data: string | Uint8Array,
    options: { mode?: number } = {},
  ): Promise<void> {
    if (options.mode !== undefined) {
      await this.client.sandboxRequest<void>(
        this.sandbox.sandboxId,
        this.sandbox.accessToken,
        "PUT",
        "/v1/files",
        {
          path,
          content: encodeBase64(typeof data === "string" ? new TextEncoder().encode(data) : data),
          mode: options.mode,
        },
      )
      return
    }
    const bytes = typeof data === "string" ? new TextEncoder().encode(data) : data
    await this.client.sandboxBytes(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      "PUT",
      `/v1/files/stream?path=${encodeURIComponent(path)}`,
      bytes,
    )
  }

  async downloadUrl(path: string, expiresInSeconds = 300): Promise<string> {
    const result = await this.client.signedFileUrl(this.sandbox.sandboxId, {
      path,
      operation: "download",
      expiresInSeconds,
    })
    return result.url
  }

  async uploadUrl(path: string, expiresInSeconds = 300): Promise<string> {
    const result = await this.client.signedFileUrl(this.sandbox.sandboxId, {
      path,
      operation: "upload",
      expiresInSeconds,
    })
    return result.url
  }

  async *watch(path: string): AsyncGenerator<FileInfo> {
    for await (const event of this.client.sandboxStream(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      `/v1/files/watch?path=${encodeURIComponent(path)}`,
    )) {
      if (event.type === "change" && event.file) yield event.file as FileInfo
    }
  }

  list(path = "."): Promise<FileEntry[]> {
    return this.client.sandboxRequest<FileEntry[]>(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      "GET",
      `/v1/files/list?path=${encodeURIComponent(path)}`,
    )
  }

  getInfo(path: string): Promise<FileInfo> {
    return this.client.sandboxRequest<FileInfo>(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      "GET",
      `/v1/files/info?path=${encodeURIComponent(path)}`,
    )
  }

  async exists(path: string): Promise<boolean> {
    try {
      await this.getInfo(path)
      return true
    } catch (error) {
      if (error instanceof APIError && error.status === 404) return false
      throw error
    }
  }

  async makeDir(path: string): Promise<void> {
    await this.client.sandboxRequest<void>(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      "POST",
      `/v1/files/mkdir?path=${encodeURIComponent(path)}`,
    )
  }

  async remove(path: string): Promise<void> {
    await this.client.sandboxRequest<void>(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      "DELETE",
      `/v1/files?path=${encodeURIComponent(path)}`,
    )
  }

  async rename(from: string, to: string): Promise<void> {
    await this.client.sandboxRequest<void>(
      this.sandbox.sandboxId,
      this.sandbox.accessToken,
      "POST",
      "/v1/files/rename",
      { from, to },
    )
  }
}
