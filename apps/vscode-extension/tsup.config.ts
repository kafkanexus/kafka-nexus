import { defineConfig } from "tsup";

export default defineConfig([
  {
    // Extension host (Node, CommonJS). `vscode` is provided by the host; everything else is bundled.
    entry: { extension: "src/extension.ts" },
    format: ["cjs"],
    platform: "node",
    target: "node20",
    external: ["vscode"],
    noExternal: [/^(?!vscode$).*/],
    sourcemap: true,
  },
  {
    // Webview script (browser, sandboxed). No network access: all data arrives via postMessage.
    entry: { webview: "src/webview/main.ts" },
    format: ["iife"],
    platform: "browser",
    target: "es2022",
    noExternal: [/.*/],
    sourcemap: false,
  },
]);
