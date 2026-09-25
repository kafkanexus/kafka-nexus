import { describe, expect, it, vi } from "vitest";
import { ApiClient, ApiError } from "../src/lib/api";

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

const topic = {
  name: "t",
  isInternal: false,
  partitionCount: 1,
  replicationFactor: 1,
  underReplicatedPartitions: 0,
  offlinePartitions: 0,
  partitions: [],
};

describe("ApiClient", () => {
  it("unwraps the data envelope, validates shape and sends the bearer token", async () => {
    const fetchImpl = vi.fn(async () => json(200, { data: [topic] }));
    const api = new ApiClient({ baseUrl: "http://d/", getToken: () => "tok", fetchImpl: fetchImpl as never });

    expect(await api.topics("c 1")).toEqual([topic]);
    const [url, init] = fetchImpl.mock.calls[0] as unknown as [string, RequestInit];

    expect(url).toBe("http://d/api/topics?cluster=c%201");
    expect((init.headers as Record<string, string>).authorization).toBe("Bearer tok");
  });

  it("turns error envelopes into ApiError with the daemon's code", async () => {
    const api = new ApiClient({
      fetchImpl: (async () =>
        json(409, {
          error: { code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION", message: "confirm", retriable: false },
        })) as never,
    });

    const err = await api.updateTopicConfigs("t", { configs: { "retention.ms": "1" } }).catch((e) => e);

    expect(err).toBeInstanceOf(ApiError);
    expect(err.status).toBe(409);
    expect(err.body.code).toBe("DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION");
  });

  it("maps network failures and malformed payloads to ApiError", async () => {
    const down = new ApiClient({
      fetchImpl: (async () => {
        throw new TypeError("Failed to fetch");
      }) as never,
    });

    await expect(down.health()).rejects.toMatchObject({ status: 0, body: { retriable: true } });
    const weird = new ApiClient({ fetchImpl: (async () => json(200, { data: { unexpected: 1 } })) as never });

    await expect(weird.topics()).rejects.toMatchObject({ body: { code: "INTERNAL_ERROR" } });

    const html = new ApiClient({
      fetchImpl: (async () => new Response("<html>502</html>", { status: 502 })) as never,
    });

    await expect(html.topics()).rejects.toMatchObject({
      status: 502,
      body: { code: "INTERNAL_ERROR", retriable: true },
    });
  });

  it("PATCH sends a JSON body", async () => {
    const fetchImpl = vi.fn(async () =>
      json(200, { data: { topic: "t", applied: false, dryRun: true, changes: [] } }),
    );

    const api = new ApiClient({ fetchImpl: fetchImpl as never });

    await api.updateTopicConfigs("t", { configs: { "retention.ms": "1000000" }, dryRun: true });
    const init = (fetchImpl.mock.calls[0] as unknown as [string, RequestInit])[1];

    expect(init.method).toBe("PATCH");
    expect(JSON.parse(init.body as string)).toEqual({ configs: { "retention.ms": "1000000" }, dryRun: true });
  });
});
