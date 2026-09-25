/**
 * The optional daemon API token is entered by the operator at runtime and kept only in sessionStorage.
 * It is never baked into the bundle (build-time env vars would ship it to every visitor).
 */
const KEY = "kafka-nexus.apiToken";
const listeners = new Set<() => void>();

export function getApiToken(): string | undefined {
  try {
    return sessionStorage.getItem(KEY) ?? undefined;
  } catch {
    return undefined;
  }
}

export function setApiToken(token: string | undefined): void {
  try {
    if (token) sessionStorage.setItem(KEY, token);
    else sessionStorage.removeItem(KEY);
  } catch {
    /* storage unavailable */
  }

  listeners.forEach((l) => l());
}

let epoch = 0;

/** Snapshot that changes whenever the token changes OR the host reports it changed (VS Code SecretStorage). */
export function getTokenVersion(): string {
  return `${getApiToken() ?? ""}#${epoch}`;
}

/** Tell the app the credential changed elsewhere (the extension host owns it in VS Code). */
export function notifyApiTokenChanged(): void {
  epoch++;
  listeners.forEach((l) => l());
}

export function subscribeApiToken(cb: () => void): () => void {
  listeners.add(cb);

  return () => listeners.delete(cb);
}
