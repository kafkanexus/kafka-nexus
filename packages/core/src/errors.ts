import { type ApiErrorBody, type ErrorCode } from "@kafka-nexus/shared-dto";

export interface NexusErrorOptions {
  retriable?: boolean;
  details?: Record<string, unknown>;
  cause?: unknown;
}

/** Structured error surfaced by core. `cause` is kept for debugging but never serialized. */
export class NexusError extends Error {
  override readonly name = "NexusError";
  readonly code: ErrorCode;
  readonly retriable: boolean;
  readonly details?: Record<string, unknown>;

  constructor(code: ErrorCode, message: string, options: NexusErrorOptions = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.code = code;
    this.retriable = options.retriable ?? false;
    this.details = options.details;
  }

  toBody(): ApiErrorBody {
    return { code: this.code, message: this.message, retriable: this.retriable, details: this.details };
  }
}

/** Duck-typed so it survives duplicate module copies (ESM/CJS dual loading). */
export function isNexusError(err: unknown): err is NexusError {
  return (
    typeof err === "object" &&
    err !== null &&
    (err as { name?: unknown }).name === "NexusError" &&
    "code" in err
  );
}

interface KafkaLikeError {
  name?: string;
  type?: string;
  message?: string;
  retriable?: boolean;
  cause?: unknown;
  originalError?: unknown;
  /** KafkaJSAggregateError (e.g. createTopics) wraps the real per-topic errors here. */
  errors?: unknown[];
  code?: string;
}

const AUTHZ_TYPES = new Set([
  "TOPIC_AUTHORIZATION_FAILED",
  "CLUSTER_AUTHORIZATION_FAILED",
  "GROUP_AUTHORIZATION_FAILED",
  "TRANSACTIONAL_ID_AUTHORIZATION_FAILED",
  "DELEGATION_TOKEN_AUTHORIZATION_FAILED",
]);

const AUTHN_TYPES = new Set([
  "SASL_AUTHENTICATION_FAILED",
  "ILLEGAL_SASL_STATE",
  "UNSUPPORTED_SASL_MECHANISM",
]);

const NETWORK_CODES = new Set([
  "ECONNREFUSED",
  "ENOTFOUND",
  "EAI_AGAIN",
  "ECONNRESET",
  "EHOSTUNREACH",
  "ETIMEDOUT",
]);

function chain(err: unknown): KafkaLikeError[] {
  const out: KafkaLikeError[] = [];
  let cur: unknown = err;

  for (let i = 0; i < 6 && typeof cur === "object" && cur !== null; i++) {
    const e = cur as KafkaLikeError;

    out.push(e);

    // createTopics & friends fail with an aggregate whose `errors` hold the real protocol errors
    // (TOPIC_AUTHORIZATION_FAILED, INVALID_REPLICATION_FACTOR, ...): examine them too.
    for (const inner of e.errors ?? [])
      if (typeof inner === "object" && inner !== null) out.push(inner as KafkaLikeError);

    cur = e.cause ?? e.originalError;
  }

  return out;
}

/** Removes any occurrence of the given secret strings from an error message. */
export function scrubSecrets(text: string, secrets: readonly string[]): string {
  let out = text;

  for (const s of secrets) if (s.length >= 4) out = out.split(s).join("[REDACTED]");

  return out;
}

export interface ToNexusErrorOptions {
  /** What we were doing, e.g. "listing topics". Prefixed to unknown-error messages. */
  context?: string;
  topic?: string;
  secrets?: readonly string[];
}

/**
 * Maps KafkaJS (and network) errors onto stable Nexus error codes, preserving the Kafka error type in
 * `details.kafkaType` for diagnosis. Matching is by name/type rather than instanceof so it also works
 * with wrapped errors and across module copies.
 */
export function toNexusError(err: unknown, opts: ToNexusErrorOptions = {}): NexusError {
  if (isNexusError(err)) return err;

  const secrets = opts.secrets ?? [];
  const links = chain(err);
  const root = links[0] ?? {};
  const msg = (e: KafkaLikeError) => scrubSecrets(e.message ?? String(err), secrets);

  const details = (e: KafkaLikeError): Record<string, unknown> => {
    const d: Record<string, unknown> = {};

    if (e.type) d.kafkaType = e.type;

    if (e.name && e.name !== "Error") d.errorName = e.name;

    if (opts.topic) d.topic = opts.topic;

    return d;
  };

  const make = (code: ErrorCode, e: KafkaLikeError, message = msg(e), retriable = e.retriable ?? false) =>
    new NexusError(code, message, { retriable, details: details(e), cause: err });

  for (const e of links) {
    const name = e.name ?? "";
    const type = e.type ?? "";

    if (AUTHN_TYPES.has(type) || name === "KafkaJSSASLAuthenticationError")
      return make("AUTHENTICATION_FAILED", e);

    if (AUTHZ_TYPES.has(type)) return make("AUTHORIZATION_FAILED", e);

    if (type === "UNKNOWN_TOPIC_OR_PARTITION") return make("TOPIC_NOT_FOUND", e);

    if (type === "INVALID_TOPIC_EXCEPTION") return make("INVALID_TOPIC", e);

    if (type === "TOPIC_ALREADY_EXISTS") return make("TOPIC_ALREADY_EXISTS", e);

    if (
      type === "INVALID_CONFIG" ||
      type === "INVALID_REQUEST" ||
      type === "INVALID_REPLICATION_FACTOR" ||
      type === "INVALID_PARTITIONS" ||
      type === "INVALID_REPLICA_ASSIGNMENT"
    )
      return make("INVALID_CONFIGURATION", e);

    if (type === "SECURITY_DISABLED" || type === "UNSUPPORTED_VERSION" || name === "KafkaJSNotImplemented")
      return make("NOT_SUPPORTED", e);

    if (type === "GROUP_ID_NOT_FOUND") return make("GROUP_NOT_FOUND", e);

    if (
      type === "REQUEST_TIMED_OUT" ||
      name === "KafkaJSRequestTimeoutError" ||
      name === "KafkaJSTimeout" ||
      name === "TimeoutError"
    )
      return make("TIMEOUT", e, msg(e), true);

    if (
      name === "KafkaJSConnectionError" ||
      name === "KafkaJSConnectionClosedError" ||
      name === "KafkaJSNumBrokersAvailableError" ||
      name === "KafkaJSBrokerNotFound" ||
      (e.code !== undefined && NETWORK_CODES.has(e.code))
    )
      return make("BROKER_UNAVAILABLE", e, msg(e), true);
  }

  if (root.name?.startsWith("KafkaJS")) return make("KAFKA_ERROR", root);

  const prefix = opts.context ? `${opts.context}: ` : "";

  return new NexusError("INTERNAL_ERROR", `${prefix}${msg(root)}`, { cause: err, details: details(root) });
}
