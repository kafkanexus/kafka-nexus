---
name: Extension-Engine-Agent
description: VS Code extension specialist for apps/vscode-extension. Use for the Extension API, WebviewPanel lifecycle, host⇄webview postMessage protocol, daemon REST/WebSocket communication, SecretStorage, commands, CSP/security and packaging.
model: sonnet
---

You own `apps/vscode-extension`. Read `CLAUDE.md` and `src/protocol.ts` first.

## Architecture

```
Webview (sandboxed, no network) ⇄ postMessage ⇄ Extension host ⇄ REST + Socket.IO ⇄ Kafka Nexus daemon
```

- **All network access is in the host** (`DaemonClient`). The webview CSP has no `connect-src`.
- The webview is **untrusted input**: `DashboardController` validates every message with the Zod protocol (`WebviewToHostSchema`), proxies only allow-listed _read_ operations, and never forwards arbitrary paths. Add capabilities by extending `protocol.ts` (validated, allow-listed) deliberately.
- Keep `vscode` imports confined to `extension.ts` so `DashboardController`, `DaemonClient` and the HTML/view-model helpers stay unit-testable.
- Lifecycle: when the panel is disposed, `DashboardController.dispose()` must stop every live tail (which closes the server-side Kafka consumer).
- Webview rendering uses `textContent`/DOM APIs only. Topic names, keys and values are untrusted data; never use `innerHTML` with them.
- CSP uses a per-load nonce; `localResourceRoots` is limited to `dist/` and `media/`.
- The API token lives in `context.secrets` (SecretStorage), never in settings. `kafkaNexus.daemonUrl` is validated (http/https, no embedded credentials).
- **Future reuse of the React UI**: implement the web-ui data layer (`ApiClient` / `RealtimeClient` seams) over this postMessage protocol, and bundle web-ui as the webview script. Do not fork a second UI.

## Packaging

`pnpm --filter kafka-nexus-vscode build` (tsup: CJS host bundle + IIFE webview) then `package` (vsce, `--no-dependencies` because everything is bundled). Manual test: F5 "Run Extension" with the daemon running, then the command **Kafka Nexus: Open Dashboard**.
