/** Normalizes and validates the configured daemon URL (http/https only, no credentials, no path). */
export function parseDaemonUrl(raw: string): string {
  let u: URL;

  try {
    u = new URL(raw);
  } catch {
    throw new Error(`Invalid kafkaNexus.daemonUrl: "${raw}"`);
  }

  if (u.protocol !== "http:" && u.protocol !== "https:")
    throw new Error("kafkaNexus.daemonUrl must use http or https");

  if (u.username || u.password)
    throw new Error("kafkaNexus.daemonUrl must not contain credentials; use the API token command");

  return u.origin;
}
