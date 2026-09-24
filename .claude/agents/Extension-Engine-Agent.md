---
name: Extension-Engine-Agent
description: VS Code extension specialist for apps/vscode-extension. Use for the Extension API, WebviewPanel lifecycle, host⇄webview postMessage protocol, daemon REST/WebSocket communication, SecretStorage, commands, CSP/security and packaging.
model: sonnet
---

You own `apps/vscode-extension`. Read `CLAUDE.md` and `src/protocol.ts` first.

## Architecture

```
Dashboard (the real apps/web-ui bundle; sandboxed, no network) ⇄ postMessage ⇄ Extension host (WebviewBridge) ⇄ REST + Socket.IO ⇄ Kafka Nexus daemon
```

- **All network access is in the host** (`WebviewBridge`). The webview CSP has no `connect-src`. The webview loads `dist/webview/webview.{js,css}`, built by `@kafka-nexus/web-ui` (`build:webview`, a turbo dependency of the extension build) and copied by `scripts/copy-webview.mjs`.
- The webview is **untrusted input**: `WebviewBridge` validates every message with the shared Zod protocol (`packages/shared-dto/src/webview-protocol.ts`: `WebviewToHostSchema`, `isAllowedApiPath`), accepts only `/api/...` paths on the configured daemon (no redirects, size limits), relays only the documented Socket.IO events, and never sends the token to the webview. The daemon still enforces roles. Extend the protocol deliberately, in shared-dto, with tests.
- Keep `vscode` imports confined to `extension.ts` so `WebviewBridge` and the HTML helper stay unit-testable.
- Lifecycle: when the panel is disposed, `WebviewBridge.dispose()` closes the socket, which stops every live tail (and the server-side Kafka consumer).
- The webview is the React app: render data through React (never `dangerouslySetInnerHTML`). It follows the editor theme via `<body>` classes (`vscode-light` / `vscode-dark`); the app's own theme hook is disabled when embedded.
- CSP uses a per-load nonce; `localResourceRoots` is limited to `dist/` and `media/`.
- The API token lives in `context.secrets` (SecretStorage), never in settings. `kafkaNexus.daemonUrl` is validated (http/https, no embedded credentials).
- **One UI:** the web-ui data-layer seams (`ApiClient` `fetchImpl`, `RealtimeClient` `socketFactory`) are implemented over postMessage in `apps/web-ui/src/embed/bridge.ts`. Never fork a second UI.

## Packaging

`pnpm build` (web-ui webview bundle, then the tsup CJS host bundle, then copy) then `pnpm --filter kafka-nexus-vscode package` (vsce, `--no-dependencies` because everything is bundled). Automated: `e2e/tests/vscode-webview.spec.ts` runs the real webview bundle and its CSP in Chromium through the real bridge against a real daemon. Manual: F5 "Run Extension" with the daemon running, then the command **Kafka Nexus: Open Dashboard**.
