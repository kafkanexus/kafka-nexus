import { randomBytes } from "node:crypto";
import * as vscode from "vscode";
import { parseDaemonUrl } from "./daemon-url";
import { WebviewBridge } from "./webview-bridge";
import { renderWebviewHtml } from "./webview-html";

const TOKEN_KEY = "kafkaNexus.apiToken";
let panel: vscode.WebviewPanel | undefined;

async function promptForToken(context: vscode.ExtensionContext): Promise<void> {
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
}

export function activate(context: vscode.ExtensionContext): void {
  context.subscriptions.push(
    vscode.commands.registerCommand("kafka-nexus.openDashboard", () => openDashboard(context)),
    vscode.commands.registerCommand("kafka-nexus.setApiToken", () => promptForToken(context)),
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

  const webviewRoot = vscode.Uri.joinPath(context.extensionUri, "dist", "webview");

  panel = vscode.window.createWebviewPanel("kafkaNexus.dashboard", "Kafka Nexus", vscode.ViewColumn.Active, {
    enableScripts: true,
    retainContextWhenHidden: true,
    // The webview can only load files from our own dist/webview folder.
    localResourceRoots: [webviewRoot],
  });
  const webview = panel.webview;
  const nonce = randomBytes(16).toString("base64");

  webview.html = renderWebviewHtml({
    nonce,
    cspSource: webview.cspSource,
    scriptUri: webview.asWebviewUri(vscode.Uri.joinPath(webviewRoot, "webview.js")).toString(),
    styleUri: webview.asWebviewUri(vscode.Uri.joinPath(webviewRoot, "webview.css")).toString(),
  });

  // The token is read from SecretStorage on every request, so changing it takes effect immediately.
  let token = await context.secrets.get(TOKEN_KEY);

  const secretsListener = context.secrets.onDidChange(async (e) => {
    if (e.key === TOKEN_KEY) token = await context.secrets.get(TOKEN_KEY);
  });

  const bridge = new WebviewBridge({
    baseUrl,
    getToken: () => token,
    post: (message) => void webview.postMessage(message),
    runCommand: async () => {
      await promptForToken(context);
      token = await context.secrets.get(TOKEN_KEY);
    },
  });

  const messageListener = webview.onDidReceiveMessage((m: unknown) => void bridge.handleMessage(m));

  panel.onDidDispose(() => {
    messageListener.dispose();
    secretsListener.dispose();
    bridge.dispose(); // closes the socket, which stops every live tail on the daemon
    panel = undefined;
  });
}
