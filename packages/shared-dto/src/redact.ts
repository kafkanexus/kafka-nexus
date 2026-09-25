export const REDACTED = "[REDACTED]";

const SENSITIVE_KEY =
  /pass(word|phrase)?|secret|token|authorization|private.?key|^key$|^cert$|^ca$|credential|sasl/i;

/**
 * Deep-copies `value`, replacing the value of any sensitive-looking key with "[REDACTED]".
 * Use before logging or serializing anything that may contain connection settings.
 */
export function redactSecrets<T>(value: T, depth = 0): T {
  if (depth > 8 || value === null || typeof value !== "object") return value;

  if (Array.isArray(value)) return value.map((v) => redactSecrets(v, depth + 1)) as unknown as T;

  const out: Record<string, unknown> = {};

  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    out[k] = SENSITIVE_KEY.test(k) && v != null ? REDACTED : redactSecrets(v, depth + 1);
  }

  return out as T;
}

/** Removes userinfo (user:password@) from a URL string; returns the input unchanged if it is not a URL. */
export function stripUrlCredentials(url: string): string {
  try {
    const u = new URL(url);

    u.username = "";
    u.password = "";

    return u.toString();
  } catch {
    return url;
  }
}
