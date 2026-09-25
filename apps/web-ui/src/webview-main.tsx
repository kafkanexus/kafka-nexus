import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { App } from "./App";
import { createBridge, type VsCodeApi } from "./embed/bridge";
import { EmbeddedProvider } from "./embed/embedded";
import { ApiClient } from "./lib/api";
import { makeQueryClient } from "./lib/queries";
import { notifyApiTokenChanged } from "./lib/token";
import { Providers } from "./providers";
import { RealtimeClient } from "./realtime/realtime-client";
import "./index.css";

declare function acquireVsCodeApi(): VsCodeApi;

/** Entry point for the VS Code webview: same dashboard, data via the extension host instead of the network. */
const bridge = createBridge(acquireVsCodeApi());

// Follow the editor's colour theme (VS Code marks <body> with vscode-light / vscode-dark / vscode-high-contrast).
const syncTheme = () =>
  document.documentElement.classList.toggle("dark", !document.body.classList.contains("vscode-light"));

syncTheme();
new MutationObserver(syncTheme).observe(document.body, { attributes: true, attributeFilter: ["class"] });

bridge.onTokenChanged(notifyApiTokenChanged);
const api = new ApiClient({ fetchImpl: bridge.fetch });
const realtime = new RealtimeClient({ socketFactory: () => bridge.socket });

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <EmbeddedProvider value={{ embedded: true, requestApiToken: () => bridge.command("setApiToken") }}>
      <Providers queryClient={makeQueryClient()} api={api} realtime={realtime}>
        <MemoryRouter>
          <App />
        </MemoryRouter>
      </Providers>
    </EmbeddedProvider>
  </StrictMode>,
);
bridge.ready();
