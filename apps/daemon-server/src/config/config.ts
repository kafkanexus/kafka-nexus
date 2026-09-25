import { readFileSync } from "node:fs";
import { z } from "zod";
import { ClusterConfigSchema, RoleSchema, type ClusterConfig, type Role } from "@kafka-nexus/shared-dto";

export const NEXUS_CONFIG = Symbol("NEXUS_CONFIG");

/** A named principal. Only the SHA-256 of its token is ever stored. */
export const UserEntrySchema = z.object({
  name: z.string().regex(/^[A-Za-z0-9._-]{1,64}$/, "User names are 1-64 characters of [A-Za-z0-9._-]"),
  role: RoleSchema,
  tokenHash: z.string().regex(/^sha256:[0-9a-f]{64}$/, 'tokenHash must be "sha256:<64 hex chars>"'),
});

export interface UserEntry {
  name: string;
  role: Role;
  tokenHash: string;
}

export interface NexusConfig {
  host: string;
  port: number;
  corsOrigins: string[];
  /** Shared bearer token. When set (or when users are configured) REST (except /api/health) and WebSocket require a token. It maps to the admin role. */
  apiToken?: string;
  /** Named users with roles (viewer / operator / admin), keyed by token hash. */
  users: UserEntry[];
  /** Reject every mutating operation regardless of role. */
  readOnly: boolean;
  /** Append audit events to this JSONL file (in addition to the in-memory ring and the log). */
  auditLogFile?: string;
  auditMemoryEntries: number;
  /** How often cluster/lag/throughput history is sampled; 0 disables the collector (and history). */
  metricsIntervalMs: number;
  metricsRetentionPoints: number;
  /** How often orphaned tail groups (left by crashed daemons) are swept; 0 disables. */
  tailSweepIntervalMs: number;
  clusters: ClusterConfig[];
  maxStreamsPerClient: number;
  maxStreamsTotal: number;
  /** Directory of the built web UI to serve at `/` (same origin as the API). Unset = API only. */
  webDir?: string;
}

export const EnvSchema = z.object({
  NEXUS_HOST: z.string().default("127.0.0.1"),
  NEXUS_PORT: z.coerce.number().int().min(0).max(65535).default(4000),
  NEXUS_CORS_ORIGINS: z.string().default("http://localhost:5173,http://127.0.0.1:5173"),
  NEXUS_API_TOKEN: z.string().min(16, "NEXUS_API_TOKEN must be at least 16 characters").optional(),
  NEXUS_MAX_STREAMS_PER_CLIENT: z.coerce.number().int().min(1).default(8),
  NEXUS_MAX_STREAMS_TOTAL: z.coerce.number().int().min(1).default(64),
  NEXUS_WEB_DIR: z.string().optional(),
  NEXUS_USERS: z.string().optional(),
  NEXUS_USERS_FILE: z.string().optional(),
  NEXUS_ALLOW_UNAUTHENTICATED: z.enum(["true", "false"]).default("false"),
  NEXUS_READ_ONLY: z.enum(["true", "false"]).default("false"),
  NEXUS_AUDIT_LOG_FILE: z.string().optional(),
  NEXUS_AUDIT_MEMORY_ENTRIES: z.coerce.number().int().min(10).max(100_000).default(1000),
  NEXUS_METRICS_INTERVAL_MS: z.coerce.number().int().min(0).default(15_000),
  NEXUS_TAIL_SWEEP_INTERVAL_MS: z.coerce.number().int().min(0).default(600_000),
  NEXUS_METRICS_RETENTION_POINTS: z.coerce.number().int().min(10).max(10_000).default(240),
  NEXUS_CLUSTERS: z.string().optional(),
  NEXUS_CLUSTERS_FILE: z.string().optional(),
  KAFKA_BROKERS: z.string().default("localhost:9092"),
  KAFKA_CLIENT_ID: z.string().default("kafka-nexus"),
  KAFKA_SECURITY_PROTOCOL: z.enum(["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"]).default("PLAINTEXT"),
  KAFKA_SASL_MECHANISM: z.enum(["plain", "scram-sha-256", "scram-sha-512", "oauthbearer", "aws"]).optional(),
  KAFKA_OAUTH_TOKEN_ENDPOINT: z.string().optional(),
  KAFKA_OAUTH_CLIENT_ID: z.string().optional(),
  KAFKA_OAUTH_CLIENT_SECRET: z.string().optional(),
  KAFKA_OAUTH_SCOPE: z.string().optional(),
  KAFKA_AWS_AUTHORIZATION_IDENTITY: z.string().optional(),
  KAFKA_AWS_ACCESS_KEY_ID: z.string().optional(),
  KAFKA_AWS_SECRET_ACCESS_KEY: z.string().optional(),
  KAFKA_AWS_SESSION_TOKEN: z.string().optional(),
  KAFKA_SASL_USERNAME: z.string().optional(),
  KAFKA_SASL_PASSWORD: z.string().optional(),
  KAFKA_SSL_CA_FILE: z.string().optional(),
  KAFKA_SSL_REJECT_UNAUTHORIZED: z.enum(["true", "false"]).default("true"),
  SCHEMA_REGISTRY_URL: z.string().optional(),
  SCHEMA_REGISTRY_USERNAME: z.string().optional(),
  SCHEMA_REGISTRY_PASSWORD: z.string().optional(),
});

function saslFromEnv(e: z.infer<typeof EnvSchema>): unknown {
  switch (e.KAFKA_SASL_MECHANISM) {
    case undefined:
      return undefined;
    case "oauthbearer":
      return {
        mechanism: "oauthbearer",
        tokenEndpoint: e.KAFKA_OAUTH_TOKEN_ENDPOINT,
        clientId: e.KAFKA_OAUTH_CLIENT_ID,
        clientSecret: e.KAFKA_OAUTH_CLIENT_SECRET,
        scope: e.KAFKA_OAUTH_SCOPE,
      };
    case "aws":
      return {
        mechanism: "aws",
        authorizationIdentity: e.KAFKA_AWS_AUTHORIZATION_IDENTITY,
        accessKeyId: e.KAFKA_AWS_ACCESS_KEY_ID,
        secretAccessKey: e.KAFKA_AWS_SECRET_ACCESS_KEY,
        sessionToken: e.KAFKA_AWS_SESSION_TOKEN,
      };
    default:
      return {
        mechanism: e.KAFKA_SASL_MECHANISM,
        username: e.KAFKA_SASL_USERNAME,
        password: e.KAFKA_SASL_PASSWORD,
      };
  }
}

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
          sasl: saslFromEnv(e),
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

  const users = loadUsers(e);

  // Fail closed: never expose an unauthenticated admin API beyond loopback unless explicitly acknowledged.
  const loopback = ["127.0.0.1", "localhost", "::1"].includes(e.NEXUS_HOST);

  if (!loopback && !e.NEXUS_API_TOKEN && users.length === 0 && e.NEXUS_ALLOW_UNAUTHENTICATED !== "true") {
    throw new ConfigError(
      `NEXUS_HOST=${e.NEXUS_HOST} is reachable from the network but no authentication is configured. ` +
        "Set NEXUS_API_TOKEN or NEXUS_USERS_FILE, bind to 127.0.0.1, or set NEXUS_ALLOW_UNAUTHENTICATED=true to accept the risk.",
    );
  }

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
    users,
    readOnly: e.NEXUS_READ_ONLY === "true",
    auditLogFile: e.NEXUS_AUDIT_LOG_FILE,
    auditMemoryEntries: e.NEXUS_AUDIT_MEMORY_ENTRIES,
    metricsIntervalMs: e.NEXUS_METRICS_INTERVAL_MS,
    metricsRetentionPoints: e.NEXUS_METRICS_RETENTION_POINTS,
    tailSweepIntervalMs: e.NEXUS_TAIL_SWEEP_INTERVAL_MS,
  };
}

function loadUsers(e: z.infer<typeof EnvSchema>): UserEntry[] {
  let raw: unknown = [];

  try {
    if (e.NEXUS_USERS_FILE) raw = JSON.parse(readFileSync(e.NEXUS_USERS_FILE, "utf8"));
    else if (e.NEXUS_USERS) raw = JSON.parse(e.NEXUS_USERS);
  } catch (err) {
    throw new ConfigError(
      `Could not read users: ${err instanceof SyntaxError ? "invalid JSON" : "unreadable file"}`,
    );
  }

  const parsed = z.array(UserEntrySchema).safeParse(raw);

  if (!parsed.success) throw new ConfigError(formatIssues("Invalid users configuration", parsed.error));

  const names = parsed.data.map((u) => u.name);

  if (new Set(names).size !== names.length) throw new ConfigError("User names must be unique");

  const hashes = parsed.data.map((u) => u.tokenHash);

  if (new Set(hashes).size !== hashes.length) throw new ConfigError("Two users share the same token");

  return parsed.data;
}
