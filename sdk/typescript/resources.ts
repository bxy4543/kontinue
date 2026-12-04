import {
  APIError,
  type TemplateCreateOptions,
  type VolumeCreateOptions,
  type SandboxCreateOptions,
} from "./types.ts"
import { type Client } from "./client.ts"
import { normalizeCreateOptions, Sandbox } from "./sandbox.ts"

export class SandboxResource {
  private readonly client: Client

  constructor(client: Client) {
    this.client = client
  }
  async create(
    templateOrOptions?: string | SandboxCreateOptions,
    options: SandboxCreateOptions = {},
  ) {
    const info = await this.client.createSandbox(normalizeCreateOptions(templateOrOptions, options))
    return new Sandbox(this.client, info)
  }
  async connect(sandboxId: string) {
    return new Sandbox(this.client, await this.client.connect(sandboxId))
  }
  async list(
    options: { state?: string; templateId?: string; cursor?: string; limit?: number } = {},
  ) {
    const page = await this.client.listSandboxes(options)
    return {
      sandboxes: page.sandboxes.map((info) => new Sandbox(this.client, info)),
      nextCursor: page.nextCursor,
    }
  }
}

export class VolumeResource {
  private readonly client: Client

  constructor(client: Client) {
    this.client = client
  }
  create(options: VolumeCreateOptions = {}) {
    return this.client.createVolume(options)
  }
  list() {
    return this.client.listVolumes()
  }
}

export class TemplateResource {
  private readonly client: Client

  constructor(client: Client) {
    this.client = client
  }
  list() {
    return this.client.listTemplates()
  }
  get(templateId: string) {
    return this.client.getTemplate(templateId)
  }
  create(options: TemplateCreateOptions) {
    return this.client.createTemplate(options)
  }
  exists(templateId: string) {
    return this.client
      .getTemplate(templateId)
      .then(() => true)
      .catch((error) =>
        error instanceof APIError && error.status === 404 ? false : Promise.reject(error),
      )
  }
}
