# VS Code extension

The extension opens the full Kafka Nexus dashboard in an editor tab, talking to a running daemon.

<picture>
  <img alt="Kafka Nexus dashboard inside VS Code, tailing a topic" src="images/vscode-messages-dark.png" width="900">
</picture>

<details>
<summary>Cluster overview in the webview</summary>

<img alt="Cluster overview inside VS Code" src="images/vscode-overview-dark.png" width="900">

</details>

## Use it

1. Run a daemon somewhere you can reach ([Getting started](getting-started.md)).
2. Install the extension (`kafka-nexus-vscode-<version>.vsix`, from a GitHub release or `pnpm --filter kafka-nexus-vscode package`): _Extensions → … → Install from VSIX_.
3. Set **Kafka Nexus: Daemon Url** (`kafkaNexus.daemonUrl`, default `http://127.0.0.1:4000`).
4. If the daemon requires a token, run **Kafka Nexus: Set Daemon API Token** (stored in VS Code's encrypted secret storage). The dashboard also offers a button for it when it gets a 401.
5. Run **Kafka Nexus: Open Dashboard**.

The dashboard follows your **editor theme** (light, dark, high contrast) and switches live when you change it.

## How it works

```mermaid
flowchart LR
  subgraph vscode["VS Code"]
    W["Dashboard (React)<br/>sandboxed webview,<br/>no network access"]
    H["Extension host<br/>WebviewBridge"]
  end
  D["Kafka Nexus daemon"]
  K[(Kafka)]
  W <-- "postMessage<br/>(validated protocol)" --> H
  H <-- "REST + Socket.IO<br/>(Bearer token)" --> D
  D --> K
```

The webview is the **same React app** as the browser dashboard; only its data layer differs. Instead of `fetch` and a WebSocket it uses a bridge that relays requests to the extension host, which talks to the daemon. That is why the sandbox can be so strict:

- The webview's content-security policy has no `connect-src`: it **cannot** contact the network itself.
- The host accepts only a fixed protocol: HTTP restricted to `/api/...` paths on the configured daemon (no redirects, size-limited), and only the documented Socket.IO events.
- The **API token lives in the host** and is never sent to the webview.
- Closing the tab closes the daemon socket, which stops every live Kafka tail immediately.

Protocol and bridge code: `packages/shared-dto/src/webview-protocol.ts`, `apps/vscode-extension/src/webview-bridge.ts`, `apps/web-ui/src/embed/`.

## Developing the extension

```bash
pnpm build                                  # builds the dashboard webview, then the extension
pnpm --filter kafka-nexus-vscode package    # → apps/vscode-extension/kafka-nexus-vscode-<version>.vsix
```

To debug, open `apps/vscode-extension` in VS Code, press **F5** (Extension Development Host), and run **Kafka Nexus: Open Dashboard**. Automated tests cover the bridge (unit) and run the real webview bundle in Chromium through the real bridge against a real daemon and Kafka (`e2e/tests/vscode-webview.spec.ts`).
