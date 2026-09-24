import { readFileSync } from "node:fs";
import { z } from "zod";
import { ClusterConfigSchema, type ClusterConfig } from "@kafka-nexus/shared-dto";

export const NEXUS_CONFIG = Symbol("NEXUS_CONFIG");

export interface NexusConfig {
  host: string;
  port: number;
  corsOrigins: string[];
  /** When set, REST (except /api/health) and WebSocket require `Bearer <token>`. */
  apiToken?: string;
  clusters: ClusterConfig[];
  maxStreamsPerClient: number;
  maxStreamsTotal: number;
  /** Directory of the built web UI to serve at `/` (same origin as the API). Unset = API only. */
  webDir?: string;
}

const EnvSchema = z.object({
  NEXUS_HOST: z.string().default("127.0.0.1"),
  NEXUS_PORT: z.coerce.number().int().min(0).max(65535).default(4000),
  NEXUS_CORS_ORIGINS: z.string().default("http://localhost:5173,http://127.0.0.1:5173"),
  NEXUS_API_TOKEN: z.string().min(16, "NEXUS_API_TOKEN must be at least 16 characters").optional(),
  NEXUS_MAX_STREAMS_PER_CLIENT: z.coerce.number().int().min(1).default(8),
  NEXUS_MAX_STREAMS_TOTAL: z.coerce.number().int().min(1).default(64),
  NEXUS_WEB_DIR: z.string().optional(),
  NEXUS_CLUSTERS: z.string().optional(),
  NEXUS_CLUSTERS_FILE: z.string().optional(),
  KAFKA_BROKERS: z.string().default("localhost:9092"),
  KAFKA_CLIENT_ID: z.string().default("kafka-nexus"),
  KAFKA_SECURITY_PROTOCOL: z.enum(["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"]).default("PLAINTEXT"),
  KAFKA_SASL_MECHANISM: z.enum(["plain", "scram-sha-256", "scram-sha-512"]).optional(),
  KAFKA_SASL_USERNAME: z.string().optional(),
  KAFKA_SASL_PASSWORD: z.string().optional(),
  KAFKA_SSL_CA_FILE: z.string().optional(),
  KAFKA_SSL_REJECT_UNAUTHORIZED: z.enum(["true", "false"]).default("true"),
  SCHEMA_REGISTRY_URL: z.string().optional(),
  SCHEMA_REGISTRY_USERNAME: z.string().optional(),
  SCHEMA_REGISTRY_PASSWORD: z.string().optional(),
});

export class ConfigError extends Error {
  override readonly name = "ConfigError";
}

function formatIssues(prefix: string, err: z.ZodError): string {
  // Paths + messages only: Zod issue text never includes the offending value for these schemas.
  return `${prefix}: ${err.issues.map((i) => `${i.path.join(".") || "(root)"} ${i.message}`).join("; ")}`;
}

/** Resolves `ca`/`cert`/`key` given as `file:` paths into PEM contents. */
function resolveFileRefs(raw: unknown): unknown {
  if (!raw || typeof raw !== "object") return raw;
  const cfg = structuredClone(raw) as { ssl?: Record<string, unknown> };
  const read = (v: unknown) =>
    typeof v === "string" && v.startsWith("file:") ? readFileSync(v.slice(5), "utf8") : v;
  if (cfg.ssl) {
    if (Array.isArray(cfg.ssl.ca)) cfg.ssl.ca = cfg.ssl.ca.map(read);
    for (const k of ["cert", "key"]) if (k in cfg.ssl) cfg.ssl[k] = read(cfg.ssl[k]);
  }
  return cfg;
}

/** Pure env → config. Throws ConfigError (without echoing secret values) on invalid input. */
export function loadConfig(env: NodeJS.ProcessEnv = process.env): NexusConfig {
  const parsed = EnvSchema.safeParse(env);
  if (!parsed.success) throw new ConfigError(formatIssues("Invalid environment", parsed.error));
  const e = parsed.data;

  let rawClusters: unknown[];
  try {
    if (e.NEXUS_CLUSTERS_FILE) rawClusters = JSON.parse(readFileSync(e.NEXUS_CLUSTERS_FILE, "utf8"));
    else if (e.NEXUS_CLUSTERS) rawClusters = JSON.parse(e.NEXUS_CLUSTERS);
    else {
      rawClusters = [
        {
          id: "default",
          bootstrapServers: e.KAFKA_BROKERS.split(",")
            .map((s) => s.trim())
            .filter(Boolean),
          clientId: e.KAFKA_CLIENT_ID,
          securityProtocol: e.KAFKA_SECURITY_PROTOCOL,
          sasl: e.KAFKA_SASL_MECHANISM
            ? {
                mechanism: e.KAFKA_SASL_MECHANISM,
                username: e.KAFKA_SASL_USERNAME,
                password: e.KAFKA_SASL_PASSWORD,
              }
            : undefined,
          ssl: e.KAFKA_SECURITY_PROTOCOL.endsWith("SSL")
            ? {
                rejectUnauthorized: e.KAFKA_SSL_REJECT_UNAUTHORIZED === "true",
                ca: e.KAFKA_SSL_CA_FILE ? [`file:${e.KAFKA_SSL_CA_FILE}`] : undefined,
              }
            : undefined,
          schemaRegistry: e.SCHEMA_REGISTRY_URL
            ? {
                url: e.SCHEMA_REGISTRY_URL,
                auth: e.SCHEMA_REGISTRY_USERNAME
                  ? { username: e.SCHEMA_REGISTRY_USERNAME, password: e.SCHEMA_REGISTRY_PASSWORD }
                  : undefined,
              }
            : undefined,
        },
      ];
    }
  } catch (err) {
    throw new ConfigError(
      `Could not read cluster configuration: ${err instanceof SyntaxError ? "invalid JSON" : "unreadable file"}`,
    );
  }
  if (!Array.isArray(rawClusters)) throw new ConfigError("Cluster configuration must be a JSON array");

  const clusters: ClusterConfig[] = [];
  for (const [i, raw] of rawClusters.entries()) {
    let resolved: unknown;
    try {
      resolved = resolveFileRefs(raw);
    } catch {
      throw new ConfigError(`clusters[${i}]: unreadable certificate/key file reference`);
    }
    const r = ClusterConfigSchema.safeParse(resolved);
    if (!r.success)
      throw new ConfigError(formatIssues(`Invalid cluster configuration (clusters[${i}])`, r.error));
    clusters.push(r.data);
  }
  const ids = clusters.map((c) => c.id);
  if (new Set(ids).size !== ids.length) throw new ConfigError("Cluster ids must be unique");

  return {
    host: e.NEXUS_HOST,
    port: e.NEXUS_PORT,
    corsOrigins: e.NEXUS_CORS_ORIGINS.split(",")
      .map((s) => s.trim())
      .filter(Boolean),
    apiToken: e.NEXUS_API_TOKEN,
    clusters,
    maxStreamsPerClient: e.NEXUS_MAX_STREAMS_PER_CLIENT,
    maxStreamsTotal: e.NEXUS_MAX_STREAMS_TOTAL,
    webDir: e.NEXUS_WEB_DIR,
  };
}
