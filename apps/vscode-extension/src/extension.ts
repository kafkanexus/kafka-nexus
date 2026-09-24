import { randomBytes } from "node:crypto";
import * as vscode from "vscode";
import { DaemonClient, parseDaemonUrl } from "./daemon-client";
import { DashboardController } from "./dashboard-controller";
import { renderWebviewHtml } from "./webview-html";

const TOKEN_KEY = "kafkaNexus.apiToken";
let panel: vscode.WebviewPanel | undefined;

export function activate(context: vscode.ExtensionContext): void {
  context.subscriptions.push(
    vscode.commands.registerCommand("kafka-nexus.openDashboard", () => openDashboard(context)),
    vscode.commands.registerCommand("kafka-nexus.setApiToken", async () => {
      const token = await vscode.window.showInputBox({
        title: "Kafka Nexus daemon API token",
        prompt: "Stored in VS Code's encrypted secret storage. Leave empty to clear.",
        password: true,
        ignoreFocusOut: true,
      });
      if (token === undefined) return;
      if (token) await context.secrets.store(TOKEN_KEY, token);
      else await context.secrets.delete(TOKEN_KEY);
      void vscode.window.showInformationMessage(
        token ? "Kafka Nexus API token saved." : "Kafka Nexus API token cleared.",
      );
    }),
    { dispose: () => panel?.dispose() },
  );
}

export function deactivate(): void {
  panel?.dispose();
}

async function openDashboard(context: vscode.ExtensionContext): Promise<void> {
  if (panel) {
    panel.reveal();
    return;
  }

  let baseUrl: string;
  try {
    baseUrl = parseDaemonUrl(
      vscode.workspace.getConfiguration("kafkaNexus").get<string>("daemonUrl", "http://127.0.0.1:4000"),
    );
  } catch (err) {
    void vscode.window.showErrorMessage((err as Error).message);
    return;
  }
  const token = await context.secrets.get(TOKEN_KEY);

  const mediaRoot = vscode.Uri.joinPath(context.extensionUri, "dist");
  const cssRoot = vscode.Uri.joinPath(context.extensionUri, "media");
  panel = vscode.window.createWebviewPanel("kafkaNexus.dashboard", "Kafka Nexus", vscode.ViewColumn.Active, {
    enableScripts: true,
    retainContextWhenHidden: true,
    // The webview can only load files from our own dist/ and media/ folders.
    localResourceRoots: [mediaRoot, cssRoot],
  });
  const webview = panel.webview;
  const nonce = randomBytes(16).toString("base64");
  webview.html = renderWebviewHtml({
    nonce,
    cspSource: webview.cspSource,
    scriptUri: webview.asWebviewUri(vscode.Uri.joinPath(mediaRoot, "webview.global.js")).toString(),
    styleUri: webview.asWebviewUri(vscode.Uri.joinPath(cssRoot, "webview.css")).toString(),
  });

  const controller = new DashboardController(
    new DaemonClient({ baseUrl, getToken: () => token }),
    (message) => void webview.postMessage(message),
  );
  const listener = webview.onDidReceiveMessage((m: unknown) => void controller.handleMessage(m));
  panel.onDidDispose(() => {
    listener.dispose();
    controller.dispose(); // stops every live tail (and thereby every server-side consumer)
    panel = undefined;
  });
}
