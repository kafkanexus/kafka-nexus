import { describe, expect, it } from "vitest";
import {
  AuditOutcome,
  ConnectionState,
  ConsumerGroupState,
  ERROR_HTTP_STATUS,
  HTTP_STATUS,
  HealthStatus,
  LinkStatus,
  Role,
  SchemaRegistryStatus,
  TopicEndReason,
  WsState,
} from "../src/index.js";

// These constants replace raw string/number literals across the repo; the wire values must never drift.
describe("named status constants", () => {
  it("expose the exact wire values", () => {
    expect(Object.values(ConnectionState)).toEqual(["connected", "degraded", "unavailable"]);
    expect(Object.values(SchemaRegistryStatus)).toEqual(["ok", "unavailable", "not_configured"]);
    expect(Object.values(HealthStatus)).toEqual(["ok", "degraded", "down"]);
    expect(Object.values(AuditOutcome)).toEqual(["ok", "denied", "error"]);
    expect(Object.values(Role)).toEqual(["viewer", "operator", "admin"]);
    expect(Object.values(TopicEndReason)).toEqual(["limit_reached", "unsubscribed", "error"]);
    expect(Object.values(WsState)).toEqual(["connect", "disconnect", "connect_error"]);
    expect(Object.values(LinkStatus)).toEqual(["connecting", "connected", "reconnecting", "disconnected"]);
  });

  it("keep Kafka's own consumer-group state names", () => {
    expect(ConsumerGroupState.Stable).toBe("Stable");
    expect(ConsumerGroupState.Empty).toBe("Empty");
    expect(ConsumerGroupState.Dead).toBe("Dead");
  });
});

describe("HTTP_STATUS", () => {
  it("maps every error code to the same status as before it was named", () => {
    expect(ERROR_HTTP_STATUS.BROKER_UNAVAILABLE).toBe(503);
    expect(ERROR_HTTP_STATUS.TOPIC_NOT_FOUND).toBe(404);
    expect(ERROR_HTTP_STATUS.DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION).toBe(409);
    expect(ERROR_HTTP_STATUS.MALFORMED_MESSAGE).toBe(422);
    expect(ERROR_HTTP_STATUS.RATE_LIMITED).toBe(429);
    expect(ERROR_HTTP_STATUS.NOT_SUPPORTED).toBe(501);
    expect(ERROR_HTTP_STATUS.INTERNAL_ERROR).toBe(HTTP_STATUS.INTERNAL_SERVER_ERROR);
  });

  it("only uses statuses that are named", () => {
    const named = new Set<number>(Object.values(HTTP_STATUS));

    for (const status of Object.values(ERROR_HTTP_STATUS)) expect(named.has(status)).toBe(true);
  });
});
