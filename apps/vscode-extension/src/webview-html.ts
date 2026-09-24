export interface WebviewHtmlOptions {
  nonce: string;
  cspSource: string;
  scriptUri: string;
  styleUri: string;
}

/**
 * The webview document. CSP: no network (`connect-src` absent → falls back to `default-src 'none'`),
 * scripts only with our nonce, styles only from the extension. All data is rendered via textContent.
 */
export function renderWebviewHtml({ nonce, cspSource, scriptUri, styleUri }: WebviewHtmlOptions): string {
  const csp = [
    "default-src 'none'",
    `style-src ${cspSource}`,
    `script-src 'nonce-${nonce}'`,
    `img-src ${cspSource} data:`,
    `font-src ${cspSource}`,
  ].join("; ");
  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta http-equiv="Content-Security-Policy" content="${csp}">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<link href="${styleUri}" rel="stylesheet">
<title>Kafka Nexus</title>
</head>
<body>
<header><h1>Kafka Nexus</h1><span id="conn" role="status"><span class="dot"></span><span id="conn-text">Connecting</span></span></header>
<div id="error" class="error" role="alert" hidden></div>
<main>
  <nav aria-label="Topics"><input id="filter" type="search" placeholder="Filter topics" aria-label="Filter topics"><ul id="topics"></ul></nav>
  <section aria-live="polite"><div id="detail" class="muted">Select a topic to tail live messages.</div></section>
</main>
<script nonce="${nonce}" src="${scriptUri}"></script>
</body>
</html>`;
}
