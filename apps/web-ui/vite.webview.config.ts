import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// Bundles the dashboard as a single classic script + stylesheet for the VS Code webview
// (no dynamic imports, no runtime network access; CSP-friendly).
export default defineConfig({
  plugins: [react()],
  base: "./",
  define: { "process.env.NODE_ENV": '"production"' },
  build: {
    outDir: "dist-webview",
    emptyOutDir: true,
    sourcemap: false,
    cssCodeSplit: false,
    chunkSizeWarningLimit: 1500,
    lib: {
      entry: "src/webview-main.tsx",
      name: "KafkaNexusWebview",
      formats: ["iife"],
      fileName: () => "webview.js",
      cssFileName: "webview",
    },
    rollupOptions: { output: { inlineDynamicImports: true } },
  },
});
