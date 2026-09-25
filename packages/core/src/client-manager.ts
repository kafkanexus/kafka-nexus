import { Kafka, logLevel, type Admin, type KafkaConfig, type LogEntry } from "kafkajs";
import {
  ClusterConfigSchema,
  toPublicClusterConfig,
  type ClusterConfig,
  type ClusterConfigInput,
  type ClusterStatus,
  type PublicClusterConfig,
  ConnectionState,
  SchemaRegistryStatus,
} from "@kafka-nexus/shared-dto";
import { AdminService } from "./admin-service.js";
import { ConsumerService } from "./consumer-service.js";
import { NexusError, scrubSecrets, toNexusError } from "./errors.js";
import { createOAuthTokenProvider } from "./oauth.js";
import { ProducerService } from "./producer-service.js";
import { noopLogger, type NexusLogger } from "./logger.js";
import { SchemaDecoder } from "./schema-decoder.js";
import { SchemaRegistryClient } from "./schema-registry.js";

export type KafkaFactory = (config: ClusterConfig, logger: NexusLogger) => Kafka;

export interface KafkaClientManagerOptions {
  logger?: NexusLogger;
  /** Override client construction (tests, alternative Kafka implementations). */
  kafkaFactory?: KafkaFactory;
  /** Upper bound for a single health probe. */
  healthTimeoutMs?: number;
  /**
   * Pause between polls while waiting for a change to become visible (topic created/deleted, config applied).
   * Multi-broker clusters propagate metadata asynchronously, so reads right after a write can be stale.
   */
  settleDelayMs?: number;
}

interface ClusterEntry {
  config: ClusterConfig;
  kafka: Kafka;
  admin?: Admin;
  adminConnecting?: Promise<Admin>;
  adminService: AdminService;
  consumerService: ConsumerService;
  producerService: ProducerService;
  registry?: SchemaRegistryClient;
  decoder?: SchemaDecoder;
  secrets: string[];
  /** Replaced admin clients waiting out a grace period so in-flight operations can finish. */
  retired: Set<Admin>;
}

function collectSecrets(cfg: ClusterConfig): string[] {
  const sasl = cfg.sasl;

  const saslSecrets =
    sasl?.mechanism === "oauthbearer"
      ? [sasl.clientSecret]
      : sasl?.mechanism === "aws"
        ? [sasl.secretAccessKey, sasl.sessionToken]
        : [sasl?.password];

  return [...saslSecrets, cfg.ssl?.passphrase, cfg.schemaRegistry?.auth?.password].filter(
    (s): s is string => typeof s === "string" && s.length > 0,
  );
}

/** Builds the KafkaJS options for a cluster. Secrets flow only into the client; nothing here logs them. */
export function buildKafkaConfig(cfg: ClusterConfig, logger: NexusLogger): KafkaConfig {
  const ssl = cfg.securityProtocol.endsWith("SSL")
    ? cfg.ssl
      ? {
          rejectUnauthorized: cfg.ssl.rejectUnauthorized,
          ca: cfg.ssl.ca,
          cert: cfg.ssl.cert,
          key: cfg.ssl.key,
          passphrase: cfg.ssl.passphrase,
          servername: cfg.ssl.servername,
        }
      : true
    : undefined;

  return {
    clientId: cfg.clientId,
    brokers: cfg.bootstrapServers,
    ssl,
    sasl: buildSasl(cfg),
    connectionTimeout: cfg.connectionTimeoutMs,
    requestTimeout: cfg.requestTimeoutMs,
    retry: { initialRetryTime: 300, retries: 3 },
    logLevel: logLevel.WARN,
    // Route KafkaJS logs through our logger, dropping the free-form `extra` payload (may echo broker/client details).
    logCreator: () => (entry: LogEntry) => {
      // "Response <Api>(...)" entries are broker error responses that our callers handle and map to
      // NexusErrors (e.g. asking for a topic that doesn't exist). Surface them at debug, not as errors.
      const level = entry.log.message.startsWith("Response ")
        ? "debug"
        : entry.level <= logLevel.ERROR
          ? "error"
          : "warn";

      logger[level](`kafkajs: ${entry.log.message}`, { cluster: cfg.id, kafkajsLogger: entry.namespace });
    },
  };
}

function buildSasl(cfg: ClusterConfig): KafkaConfig["sasl"] {
  const s = cfg.sasl;

  if (!s) return undefined;

  if (s.mechanism === "oauthbearer") {
    return { mechanism: "oauthbearer", oauthBearerProvider: createOAuthTokenProvider(s) };
  }

  if (s.mechanism === "aws") {
    return {
      mechanism: "aws",
      authorizationIdentity: s.authorizationIdentity,
      accessKeyId: s.accessKeyId,
      secretAccessKey: s.secretAccessKey,
      sessionToken: s.sessionToken,
    };
  }

  return s as KafkaConfig["sasl"]; // plain / scram-*: { mechanism, username, password }
}

const defaultFactory: KafkaFactory = (cfg, logger) => new Kafka(buildKafkaConfig(cfg, logger));

/**
 * Owns every Kafka connection in the process. All Kafka client construction goes through here so
 * credentials, TLS and lifecycle are handled in one place.
 */
export class KafkaClientManager {
  private readonly clusters = new Map<string, ClusterEntry>();
  private readonly logger: NexusLogger;
  private readonly factory: KafkaFactory;
  private readonly healthTimeoutMs: number;
  readonly settleDelayMs: number;

  constructor(options: KafkaClientManagerOptions = {}) {
    this.logger = options.logger ?? noopLogger;
    this.factory = options.kafkaFactory ?? defaultFactory;
    this.healthTimeoutMs = options.healthTimeoutMs ?? 5000;
    this.settleDelayMs = options.settleDelayMs ?? 300;
  }

  /** Validates and registers a cluster. Does not connect; connections are lazy and reused. */
  registerCluster(input: ClusterConfigInput): PublicClusterConfig {
    const parsed = ClusterConfigSchema.safeParse(input);

    if (!parsed.success) {
      throw new NexusError("INVALID_CONFIGURATION", "Invalid cluster configuration", {
        // Issue paths/messages never include the offending values.
        details: { issues: parsed.error.issues.map((i) => ({ path: i.path.join("."), message: i.message })) },
      });
    }

    const config = parsed.data;

    if (this.clusters.has(config.id)) {
      throw new NexusError("INVALID_CONFIGURATION", `Cluster "${config.id}" is already registered`);
    }

    const entry: ClusterEntry = {
      config,
      kafka: this.factory(config, this.logger),
      secrets: collectSecrets(config),
      retired: new Set(),
      registry: config.schemaRegistry
        ? new SchemaRegistryClient({
            url: config.schemaRegistry.url,
            auth: config.schemaRegistry.auth,
            requestTimeoutMs: config.schemaRegistry.requestTimeoutMs,
          })
        : undefined,
      adminService: undefined as unknown as AdminService,
      consumerService: undefined as unknown as ConsumerService,
      producerService: undefined as unknown as ProducerService,
    };

    if (entry.registry) entry.decoder = new SchemaDecoder(entry.registry);

    entry.adminService = new AdminService(this, config.id);
    entry.consumerService = new ConsumerService(this, config.id, this.logger);
    entry.producerService = new ProducerService(this, config.id);
    this.clusters.set(config.id, entry);
    this.logger.info("cluster registered", { cluster: config.id });

    return toPublicClusterConfig(config);
  }

  async removeCluster(id: string): Promise<void> {
    const entry = this.entry(id);

    await this.disconnect(id);
    this.clusters.delete(entry.config.id);
  }

  hasCluster(id: string): boolean {
    return this.clusters.has(id);
  }

  /** Public (credential-free) view of every registered cluster, in registration order. */
  listClusters(): PublicClusterConfig[] {
    return [...this.clusters.values()].map((e) => toPublicClusterConfig(e.config));
  }

  get defaultClusterId(): string | undefined {
    return this.clusters.keys().next().value;
  }

  private entry(id: string): ClusterEntry {
    const e = this.clusters.get(id);

    if (!e)
      throw new NexusError("CLUSTER_NOT_FOUND", `Unknown cluster "${id}"`, { details: { cluster: id } });

    return e;
  }

  admin(id: string): AdminService {
    return this.entry(id).adminService;
  }

  consumers(id: string): ConsumerService {
    return this.entry(id).consumerService;
  }

  producer(id: string): ProducerService {
    return this.entry(id).producerService;
  }

  /** Raw KafkaJS client, for services in this package. Not exposed beyond core. */
  getKafka(id: string): Kafka {
    return this.entry(id).kafka;
  }

  /** Decoder for Schema Registry-framed values; undefined when the cluster has no registry. */
  schemaDecoder(id: string): SchemaDecoder | undefined {
    return this.entry(id).decoder;
  }

  schemaRegistry(id: string): SchemaRegistryClient {
    const reg = this.entry(id).registry;

    if (!reg)
      throw new NexusError(
        "SCHEMA_REGISTRY_NOT_CONFIGURED",
        `Cluster "${id}" has no Schema Registry configured`,
      );

    return reg;
  }

  /** Connected, shared admin client (connections are reused; concurrent callers share one connect). */
  async getAdminClient(id: string): Promise<Admin> {
    const e = this.entry(id);

    if (e.admin) return e.admin;

    e.adminConnecting ??= (async () => {
      const admin = e.kafka.admin();

      try {
        await admin.connect();
      } catch (err) {
        await admin.disconnect().catch(() => undefined);

        throw err;
      }

      e.admin = admin;

      return admin;
    })().finally(() => {
      e.adminConnecting = undefined;
    });

    return e.adminConnecting;
  }

  /**
   * Runs `fn` against the shared admin client. KafkaJS's `fetchTopicOffsets` permanently adds the topic
   * to the client's metadata "target" set; once such a topic is deleted (or was never valid) every later
   * metadata refresh on that client fails with UNKNOWN_TOPIC_OR_PARTITION. So on that error we swap in a
   * fresh admin and retry once, and retire the tainted one, keeping the long-lived shared client healthy.
   */
  async withAdmin<T>(id: string, fn: (admin: Admin) => Promise<T>): Promise<T> {
    for (let attempt = 0; ; attempt++) {
      const admin = await this.getAdminClient(id);

      try {
        return await fn(admin);
      } catch (err) {
        if (!isUnknownTopicError(err)) throw err;

        this.retireAdmin(id, admin);

        if (attempt >= 1) throw err;
      }
    }
  }

  /** Detaches `admin` (if still current) and disconnects it after a grace period for in-flight calls. */
  private retireAdmin(id: string, admin: Admin): void {
    const e = this.clusters.get(id);

    if (!e) return;

    if (e.admin === admin) e.admin = undefined;

    if (e.retired.has(admin)) return;

    e.retired.add(admin);
    setTimeout(() => {
      e.retired.delete(admin);
      void admin.disconnect().catch(() => undefined);
    }, RETIRED_ADMIN_GRACE_MS).unref();
  }

  /** Drops the cached admin so the next call reconnects (called after connection-level failures). */
  async resetAdmin(id: string): Promise<void> {
    const e = this.clusters.get(id);
    const admin = e?.admin;

    if (!e || !admin) return;

    e.admin = undefined;
    await admin.disconnect().catch(() => undefined);
  }

  private async closeRetired(e: ClusterEntry): Promise<void> {
    const old = [...e.retired];

    e.retired.clear();
    await Promise.allSettled(old.map((a) => a.disconnect()));
  }

  /** Text safe to show to clients: this cluster's secrets removed. */
  sanitize(id: string, text: string): string {
    const e = this.clusters.get(id);

    return e ? scrubSecrets(text, e.secrets) : text;
  }

  secretsFor(id: string): readonly string[] {
    return this.clusters.get(id)?.secrets ?? [];
  }

  /** Probes brokers (and the Schema Registry, if configured). Never throws. */
  async checkHealth(id: string): Promise<ClusterStatus> {
    const e = this.entry(id);
    const started = Date.now();

    const status: ClusterStatus = {
      clusterId: id,
      kafkaClusterId: null,
      state: ConnectionState.unavailable,
      brokers: [],
      controllerId: null,
      latencyMs: null,
      checkedAt: new Date().toISOString(),
      schemaRegistry: e.registry ? SchemaRegistryStatus.unavailable : SchemaRegistryStatus.not_configured,
    };

    try {
      const desc = await withTimeout(
        this.getAdminClient(id).then((a) => a.describeCluster()),
        this.healthTimeoutMs,
      );

      status.kafkaClusterId = desc.clusterId ?? null;
      status.brokers = desc.brokers.map((b) => ({ nodeId: b.nodeId, host: b.host, port: b.port }));
      status.controllerId = desc.controller ?? null;
      status.latencyMs = Date.now() - started;
      status.state = ConnectionState.connected;
    } catch (err) {
      await this.resetAdmin(id);
      const ne = toNexusError(err, { context: "cluster health check", secrets: e.secrets });

      status.error = { code: ne.code, message: ne.message };
    }

    if (e.registry) {
      try {
        await e.registry.ping();
        status.schemaRegistry = SchemaRegistryStatus.ok;
      } catch {
        if (status.state === ConnectionState.connected) status.state = ConnectionState.degraded;
      }
    }

    return status;
  }

  async disconnect(id: string): Promise<void> {
    const e = this.entry(id);

    await e.consumerService.closeAll();
    await e.producerService.disconnect();
    await this.resetAdmin(id);
    await this.closeRetired(e);
    this.logger.info("cluster disconnected", { cluster: id });
  }

  /** Graceful shutdown: stop every active consumer, then close every admin connection. */
  async disconnectAll(): Promise<void> {
    await Promise.allSettled([...this.clusters.keys()].map((id) => this.disconnect(id)));
  }
}

const RETIRED_ADMIN_GRACE_MS = 10_000;

function isUnknownTopicError(err: unknown): boolean {
  for (
    let e: unknown = err, i = 0;
    typeof e === "object" && e !== null && i < 4;
    i++, e = (e as { cause?: unknown }).cause
  ) {
    if ((e as { type?: string }).type === "UNKNOWN_TOPIC_OR_PARTITION") return true;
  }

  return false;
}

function withTimeout<T>(p: Promise<T>, ms: number): Promise<T> {
  let timer: NodeJS.Timeout;

  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      const err = new Error(`Timed out after ${ms}ms`);

      err.name = "TimeoutError";
      reject(err);
    }, ms);
  });

  return Promise.race([p, timeout]).finally(() => clearTimeout(timer));
}
