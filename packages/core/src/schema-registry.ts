import { NexusError } from "./errors.js";

export interface SchemaRegistryOptions {
  url: string;
  auth?: { username: string; password: string };
  requestTimeoutMs?: number;
  fetchImpl?: typeof fetch;
}

export interface RegisteredSchema {
  subject?: string;
  version?: number;
  id?: number;
  schemaType: "AVRO" | "PROTOBUF" | "JSON";
  schema: string;
  /** Number of schema references (imports). Decoding of schemas with references is not supported. */
  references?: number;
}

/** Thin Confluent-compatible Schema Registry REST client (read-only). */
export class SchemaRegistryClient {
  private readonly base: string;
  private readonly headers: Record<string, string>;
  private readonly timeout: number;
  private readonly fetchImpl: typeof fetch;

  constructor(opts: SchemaRegistryOptions) {
    const u = new URL(opts.url);

    // Credentials belong in `auth`; never keep userinfo in the base URL where it could end up in errors.
    u.username = "";
    u.password = "";
    this.base = u.toString().replace(/\/$/, "");
    this.headers = { accept: "application/vnd.schemaregistry.v1+json" };

    if (opts.auth) {
      this.headers.authorization = `Basic ${Buffer.from(`${opts.auth.username}:${opts.auth.password}`).toString("base64")}`;
    }

    this.timeout = opts.requestTimeoutMs ?? 10_000;
    this.fetchImpl = opts.fetchImpl ?? fetch;
  }

  private async get<T>(path: string): Promise<T> {
    let res: Response;

    try {
      res = await this.fetchImpl(`${this.base}${path}`, {
        headers: this.headers,
        signal: AbortSignal.timeout(this.timeout),
      });
    } catch (cause) {
      const timedOut =
        cause instanceof Error && (cause.name === "TimeoutError" || cause.name === "AbortError");

      throw new NexusError(
        "SCHEMA_REGISTRY_ERROR",
        timedOut ? "Schema Registry request timed out" : "Schema Registry is unreachable",
        {
          retriable: true,
          details: { path },
          cause,
        },
      );
    }

    if (!res.ok) {
      let registryMessage: string | undefined;

      try {
        registryMessage = ((await res.json()) as { message?: string }).message;
      } catch {
        /* non-JSON error body */
      }

      throw new NexusError(
        "SCHEMA_REGISTRY_ERROR",
        `Schema Registry responded ${res.status}${registryMessage ? `: ${registryMessage}` : ""}`,
        {
          retriable: res.status >= 500,
          details: { path, status: res.status },
        },
      );
    }

    return (await res.json()) as T;
  }

  async ping(): Promise<void> {
    await this.get<unknown>("/subjects");
  }

  listSubjects(): Promise<string[]> {
    return this.get<string[]>("/subjects");
  }

  async getLatestSchema(subject: string): Promise<RegisteredSchema> {
    const r = await this.get<
      Omit<RegisteredSchema, "schemaType"> & { schemaType?: RegisteredSchema["schemaType"] }
    >(`/subjects/${encodeURIComponent(subject)}/versions/latest`);

    return { ...r, schemaType: r.schemaType ?? "AVRO" };
  }

  async getSchemaById(id: number): Promise<RegisteredSchema> {
    const r = await this.get<{
      schema: string;
      schemaType?: RegisteredSchema["schemaType"];
      references?: unknown[];
    }>(`/schemas/ids/${id}`);

    return {
      id,
      schema: r.schema,
      schemaType: r.schemaType ?? "AVRO",
      references: r.references?.length ?? 0,
    };
  }
}
