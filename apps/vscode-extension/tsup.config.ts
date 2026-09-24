import { defineConfig } from "tsup";

// Extension host bundle (Node, CommonJS). `vscode` is provided by the host; everything else is bundled.
// The dashboard webview is built by @kafka-nexus/web-ui (`build:webview`) and copied in by scripts/copy-webview.mjs.
export default defineConfig({
  entry: { extension: "src/extension.ts" },
  format: ["cjs"],
  platform: "node",
  target: "node20",
  external: ["vscode"],
  noExternal: [/^(?!vscode$).*/],
  sourcemap: true,
});
