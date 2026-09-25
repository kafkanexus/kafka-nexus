import { describe, expect, it } from "vitest";
import {
  AclEntrySchema,
  ClusterConfigSchema,
  CreateTopicSchema,
  ProduceRequestSchema,
  WebviewToHostSchema,
  isAllowedApiPath,
  ReassignPartitionsSchema,
  TopicConfigOverrideSchema,
  hasRole,
  redactSecrets,
  toPublicClusterConfig,
} from "../src/index.js";

describe("topic override with reset", () => {
  it("accepts set-only, reset-only and mixed bodies", () => {
    expect(TopicConfigOverrideSchema.safeParse({ configs: { "retention.ms": "1000000" } }).success).toBe(
      true,
    );
    const reset = TopicConfigOverrideSchema.parse({ reset: ["retention.ms"] });

    expect(reset.configs).toEqual({});
    expect(
      TopicConfigOverrideSchema.safeParse({ configs: { "segment.ms": "5000" }, reset: ["retention.ms"] })
        .success,
    ).toBe(true);
  });
  it("rejects empty bodies and set+reset of one key", () => {
    expect(TopicConfigOverrideSchema.safeParse({}).success).toBe(false);
    expect(
      TopicConfigOverrideSchema.safeParse({ configs: { "segment.ms": "5000" }, reset: ["segment.ms"] })
        .success,
    ).toBe(false);
    expect(TopicConfigOverrideSchema.safeParse({ reset: ["bad key"] }).success).toBe(false);
  });
});

describe("topic creation, producing, reassignment, ACL schemas", () => {
  it("applies defaults and validates limits", () => {
    expect(CreateTopicSchema.parse({ name: "t" })).toMatchObject({
      partitions: 1,
      replicationFactor: 1,
      configs: {},
    });
    expect(CreateTopicSchema.safeParse({ name: "t", partitions: 0 }).success).toBe(false);
    expect(CreateTopicSchema.safeParse({ name: "bad name" }).success).toBe(false);
  });
  it("produce requests default to utf8 and allow tombstones", () => {
    expect(ProduceRequestSchema.parse({ value: "x" })).toMatchObject({ encoding: "utf8", headers: {} });
    expect(ProduceRequestSchema.parse({ key: "k", value: null }).value).toBeNull();
    expect(ProduceRequestSchema.safeParse({}).success).toBe(false);
    expect(ProduceRequestSchema.safeParse({ value: "x", encoding: "hex" }).success).toBe(false);
  });
  it("validates reassignments and ACL entries", () => {
    expect(
      ReassignPartitionsSchema.safeParse({ partitions: [{ partition: 0, replicas: [1, 2] }] }).success,
    ).toBe(true);
    expect(ReassignPartitionsSchema.safeParse({ partitions: [] }).success).toBe(false);
    expect(ReassignPartitionsSchema.safeParse({ partitions: [{ partition: 0, replicas: [] }] }).success).toBe(
      false,
    );

    const acl = {
      resourceType: "topic",
      resourceName: "t",
      principal: "User:a",
      operation: "read",
      permission: "allow",
    };

    expect(AclEntrySchema.parse(acl)).toMatchObject({ patternType: "literal", host: "*" });
    expect(AclEntrySchema.safeParse({ ...acl, principal: "alice" }).success).toBe(false);
    expect(AclEntrySchema.safeParse({ ...acl, operation: "sudo" }).success).toBe(false);
  });
});

describe("roles and new SASL mechanisms", () => {
  it("orders roles viewer < operator < admin", () => {
    expect(hasRole("admin", "operator")).toBe(true);
    expect(hasRole("operator", "operator")).toBe(true);
    expect(hasRole("viewer", "operator")).toBe(false);
  });
  it("parses oauthbearer/aws and never leaks their secrets publicly", () => {
    const o = ClusterConfigSchema.parse({
      id: "o",
      bootstrapServers: ["b:1"],
      securityProtocol: "SASL_SSL",
      sasl: {
        mechanism: "oauthbearer",
        tokenEndpoint: "https://idp/t",
        clientId: "c",
        clientSecret: "topsecret",
      },
    });

    const a = ClusterConfigSchema.parse({
      id: "a",
      bootstrapServers: ["b:1"],
      securityProtocol: "SASL_SSL",
      sasl: { mechanism: "aws", authorizationIdentity: "A", accessKeyId: "K", secretAccessKey: "awssecret" },
    });

    expect(JSON.stringify([toPublicClusterConfig(o), toPublicClusterConfig(a)])).not.toMatch(
      /topsecret|awssecret/,
    );
    expect(JSON.stringify(redactSecrets(o))).not.toContain("topsecret");
    expect(JSON.stringify(redactSecrets(a))).not.toContain("awssecret");
  });
});

describe("webview protocol", () => {
  it("only allows plain /api paths", () => {
    for (const ok of [
      "/api/topics",
      "/api/topics/orders/configs?cluster=prod",
      "/api/metrics/lag?group=g&cluster=c",
      "/api/topics/a.b-c_d/messages",
    ]) {
      expect(isAllowedApiPath(ok)).toBe(true);
    }

    for (const bad of [
      "/metrics",
      "/api",
      "api/topics",
      "http://evil.example/api/x",
      "//evil/api/x",
      "/api/../etc/passwd",
      "/api/topics/%2e%2e/x",
      "/api/topics/%2F",
      "/api/x\\y",
      "/api/topics?a=1?b=2",
      "/api/topics with space",
      `/api/${"a".repeat(3000)}`,
      "/api/\u0000",
    ]) {
      expect(isAllowedApiPath(bad), bad).toBe(false);
    }
  });
  it("validates messages from the webview", () => {
    expect(
      WebviewToHostSchema.safeParse({ type: "http", id: 1, method: "GET", path: "/api/topics" }).success,
    ).toBe(true);
    expect(
      WebviewToHostSchema.safeParse({ type: "http", id: 1, method: "PUT", path: "/api/topics" }).success,
    ).toBe(false);
    expect(
      WebviewToHostSchema.safeParse({ type: "http", id: 1, method: "GET", path: "/etc/passwd" }).success,
    ).toBe(false);
    expect(
      WebviewToHostSchema.safeParse({ type: "ws.emit", id: 2, event: "topic.subscribe", payload: {} })
        .success,
    ).toBe(true);
    expect(
      WebviewToHostSchema.safeParse({ type: "ws.emit", id: 2, event: "internal.secret", payload: {} })
        .success,
    ).toBe(false);
    expect(WebviewToHostSchema.safeParse({ type: "command", command: "setApiToken" }).success).toBe(true);
    expect(
      WebviewToHostSchema.safeParse({ type: "command", command: "workbench.action.terminal.new" }).success,
    ).toBe(false);
    expect(WebviewToHostSchema.safeParse({ type: "eval" }).success).toBe(false);
  });
});
