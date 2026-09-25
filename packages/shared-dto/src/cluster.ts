import { z } from "zod";
import { ClusterIdSchema } from "./common.js";
import { stripUrlCredentials } from "./redact.js";

const HOST_PORT = /^[a-zA-Z0-9._-]+:\d{1,5}$|^\[[0-9a-fA-F:]+\]:\d{1,5}$/;

export const SecurityProtocolSchema = z.enum(["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"]);

export type SecurityProtocol = z.infer<typeof SecurityProtocolSchema>;

export const SaslMechanismSchema = z.enum(["plain", "scram-sha-256", "scram-sha-512", "oauthbearer", "aws"]);

export type SaslMechanism = z.infer<typeof SaslMechanismSchema>;

export const SaslConfigSchema = z.discriminatedUnion("mechanism", [
  z.object({ mechanism: z.literal("plain"), username: z.string().min(1), password: z.string().min(1) }),
  z.object({
    mechanism: z.literal("scram-sha-256"),
    username: z.string().min(1),
    password: z.string().min(1),
  }),
  z.object({
    mechanism: z.literal("scram-sha-512"),
    username: z.string().min(1),
    password: z.string().min(1),
  }),
  /** OAUTHBEARER using the OAuth2 client-credentials grant against `tokenEndpoint`. */
  z.object({
    mechanism: z.literal("oauthbearer"),
    tokenEndpoint: z.url(),
    clientId: z.string().min(1),
    clientSecret: z.string().min(1),
    scope: z.string().optional(),
  }),
  /** AWS MSK IAM. */
  z.object({
    mechanism: z.literal("aws"),
    authorizationIdentity: z.string().min(1),
    accessKeyId: z.string().min(1),
    secretAccessKey: z.string().min(1),
    sessionToken: z.string().optional(),
  }),
]);

export type SaslConfig = z.infer<typeof SaslConfigSchema>;

export const SslConfigSchema = z.object({
  rejectUnauthorized: z.boolean().default(true),
  /** PEM contents (not file paths). Loaded from disk by the daemon configuration layer. */
  ca: z.array(z.string()).optional(),
  cert: z.string().optional(),
  key: z.string().optional(),
  passphrase: z.string().optional(),
  servername: z.string().optional(),
});

export const SchemaRegistryConfigSchema = z.object({
  url: z.url(),
  auth: z.object({ username: z.string().min(1), password: z.string().min(1) }).optional(),
  requestTimeoutMs: z.number().int().min(100).max(120_000).default(10_000),
});

/**
 * Full connection settings for one cluster, INCLUDING secrets.
 * Never send this over REST/WebSocket or log it; use {@link toPublicClusterConfig}.
 */
export const ClusterConfigSchema = z
  .object({
    id: ClusterIdSchema,
    name: z.string().min(1).max(100).optional(),
    bootstrapServers: z.array(z.string().regex(HOST_PORT, "Expected host:port")).min(1),
    clientId: z.string().min(1).max(128).default("kafka-nexus"),
    securityProtocol: SecurityProtocolSchema.default("PLAINTEXT"),
    sasl: SaslConfigSchema.optional(),
    ssl: SslConfigSchema.optional(),
    schemaRegistry: SchemaRegistryConfigSchema.optional(),
    connectionTimeoutMs: z.number().int().min(100).max(120_000).default(10_000),
    requestTimeoutMs: z.number().int().min(100).max(300_000).default(30_000),
  })
  .superRefine((cfg, ctx) => {
    const wantsSasl = cfg.securityProtocol.startsWith("SASL");
    const wantsSsl = cfg.securityProtocol.endsWith("SSL");

    if (wantsSasl && !cfg.sasl) {
      ctx.addIssue({
        code: "custom",
        path: ["sasl"],
        message: `${cfg.securityProtocol} requires sasl settings`,
      });
    }

    if (!wantsSasl && cfg.sasl) {
      ctx.addIssue({
        code: "custom",
        path: ["sasl"],
        message: `sasl is not used with ${cfg.securityProtocol}`,
      });
    }

    if (!wantsSsl && cfg.ssl) {
      ctx.addIssue({
        code: "custom",
        path: ["ssl"],
        message: `ssl is not used with ${cfg.securityProtocol}`,
      });
    }
  });

export type ClusterConfig = z.infer<typeof ClusterConfigSchema>;

export type ClusterConfigInput = z.input<typeof ClusterConfigSchema>;

/** The only cluster shape that may leave the daemon. Contains no credentials or key material. */
export const PublicClusterConfigSchema = z.object({
  id: ClusterIdSchema,
  name: z.string(),
  bootstrapServers: z.array(z.string()),
  clientId: z.string(),
  securityProtocol: SecurityProtocolSchema,
  saslMechanism: SaslMechanismSchema.optional(),
  sslEnabled: z.boolean(),
  schemaRegistryUrl: z.string().optional(),
});

export type PublicClusterConfig = z.infer<typeof PublicClusterConfigSchema>;

export function toPublicClusterConfig(cfg: ClusterConfig): PublicClusterConfig {
  return {
    id: cfg.id,
    name: cfg.name ?? cfg.id,
    bootstrapServers: cfg.bootstrapServers,
    clientId: cfg.clientId,
    securityProtocol: cfg.securityProtocol,
    saslMechanism: cfg.sasl?.mechanism,
    sslEnabled: cfg.securityProtocol.endsWith("SSL"),
    schemaRegistryUrl: cfg.schemaRegistry ? stripUrlCredentials(cfg.schemaRegistry.url) : undefined,
  };
}

export const BrokerSchema = z.object({
  nodeId: z.number().int(),
  host: z.string(),
  port: z.number().int(),
  rack: z.string().nullable().optional(),
});

export type Broker = z.infer<typeof BrokerSchema>;

export const ConnectionStateSchema = z.enum(["connected", "degraded", "unavailable"]);

export type ConnectionState = z.infer<typeof ConnectionStateSchema>;

/** Named members for call sites: `ConnectionState.connected` instead of a raw `"connected"`. */
export const ConnectionState = ConnectionStateSchema.enum;

export const SchemaRegistryStatusSchema = z.enum(["ok", "unavailable", "not_configured"]);

export type SchemaRegistryStatus = z.infer<typeof SchemaRegistryStatusSchema>;

export const SchemaRegistryStatus = SchemaRegistryStatusSchema.enum;

export const ClusterStatusSchema = z.object({
  clusterId: ClusterIdSchema,
  /** Kafka's own cluster id (from DescribeCluster), when reachable. */
  kafkaClusterId: z.string().nullable(),
  state: ConnectionStateSchema,
  brokers: z.array(BrokerSchema),
  controllerId: z.number().int().nullable(),
  latencyMs: z.number().nullable(),
  checkedAt: z.string(),
  schemaRegistry: SchemaRegistryStatusSchema.default(SchemaRegistryStatus.not_configured),
  error: z.object({ code: z.string(), message: z.string() }).optional(),
});

export type ClusterStatus = z.infer<typeof ClusterStatusSchema>;
