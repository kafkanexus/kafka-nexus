---
name: security
description: Security checklist for Kafka Nexus changes touching credentials, cluster config, REST/WebSocket input, logging, auth, CORS, or anything that reaches a browser or webview. Use before implementing and again before declaring done.
---

# Security Changes

## Checklist

- **Secrets**: SASL passwords, TLS keys/passphrases, Schema Registry credentials and the API token never appear in logs, errors, DTOs, WebSocket events, metrics, tests' snapshots or frontend bundles. Only `PublicClusterConfig` leaves the daemon. Error messages pass through `scrubSecrets`. ESLint bans logging credential-named properties and `console.*`.
- **Input**: every REST param/query/body and every WebSocket payload is Zod-validated (topic names, config keys, cluster ids, group ids). Never interpolate unvalidated input into paths, Kafka calls or HTML.
- **Destructive operations**: config changes that may delete data need `allowDestructive`; keep the confirmation path intact in core, daemon and UI.
- **Auth boundary**: default bind is loopback; a non-loopback bind without a token or users **refuses to start** (`NEXUS_ALLOW_UNAUTHENTICATED` waives it). Tokens are compared by SHA-256 digest in constant time; users are stored as hashes only. Roles (viewer < operator < admin) are enforced in `AuthGuard` via `@Requires(...)`; anything above viewer is a mutation, also blocked by `NEXUS_READ_ONLY`. Every mutation is `@Audited` (never log message contents). `docs.test.ts` checks the documented roles against enforcement. Document any change to this posture in `docs/security.md`.
- **CORS/Origins**: allow-list via `NEXUS_CORS_ORIGINS`; never `*` with credentials.
- **Resource limits**: per-client and global stream caps, bounded payload size (`maxPayloadBytes`), bounded Socket.IO buffer (64 KiB), bounded client buffers. New streaming features need equivalent limits.
- **Webview/VS Code**: CSP with nonce and no `connect-src`; webview messages validated and allow-listed; `textContent` only; token in `SecretStorage`.
- **Frontend**: no credentials in `VITE_*`; the API token lives in sessionStorage only.
- **Config**: fail fast; no insecure defaults; `.env` is never committed or printed (`.claude/hooks/guard-secrets.mjs` blocks edits to it).
- **Dependencies**: prefer none; run `pnpm audit --prod` before releases.

## After the change

Update README's "Security boundaries" section if a control, limit or known limitation changed.
