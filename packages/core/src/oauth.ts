import { NexusError } from "./errors.js";

export interface OAuthClientCredentials {
  tokenEndpoint: string;
  clientId: string;
  clientSecret: string;
  scope?: string;
}

const SAFETY_MARGIN_MS = 30_000;

/**
 * OAuth2 client-credentials token source for SASL/OAUTHBEARER. Tokens are cached until shortly before
 * they expire; concurrent callers share one in-flight request. Secrets never appear in errors.
 */
export function createOAuthTokenProvider(
  cfg: OAuthClientCredentials,
  fetchImpl: typeof fetch = fetch,
  now: () => number = Date.now,
): () => Promise<{ value: string }> {
  let cached: { value: string; expiresAt: number } | undefined;
  let inflight: Promise<{ value: string; expiresAt: number }> | undefined;

  const fetchToken = async () => {
    const body = new URLSearchParams({ grant_type: "client_credentials" });

    if (cfg.scope) body.set("scope", cfg.scope);

    let res: Response;

    try {
      res = await fetchImpl(cfg.tokenEndpoint, {
        method: "POST",
        headers: {
          "content-type": "application/x-www-form-urlencoded",
          authorization: `Basic ${Buffer.from(`${encodeURIComponent(cfg.clientId)}:${encodeURIComponent(cfg.clientSecret)}`).toString("base64")}`,
        },
        body,
        signal: AbortSignal.timeout(10_000),
      });
    } catch (cause) {
      throw new NexusError("AUTHENTICATION_FAILED", "Could not reach the OAuth token endpoint", {
        retriable: true,
        cause,
      });
    }

    if (!res.ok) {
      throw new NexusError("AUTHENTICATION_FAILED", `OAuth token endpoint responded ${res.status}`, {
        retriable: res.status >= 500,
        details: { status: res.status },
      });
    }

    const json = (await res.json().catch(() => null)) as {
      access_token?: unknown;
      expires_in?: unknown;
    } | null;

    if (!json || typeof json.access_token !== "string" || json.access_token.length === 0) {
      throw new NexusError("AUTHENTICATION_FAILED", "OAuth token endpoint returned no access_token");
    }

    const ttlSeconds = typeof json.expires_in === "number" && json.expires_in > 0 ? json.expires_in : 300;

    return { value: json.access_token, expiresAt: now() + ttlSeconds * 1000 };
  };

  return async () => {
    if (cached && now() < cached.expiresAt - SAFETY_MARGIN_MS) return { value: cached.value };

    inflight ??= fetchToken()
      .then((t) => (cached = t))
      .finally(() => {
        inflight = undefined;
      });
    const t = await inflight;

    return { value: t.value };
  };
}
