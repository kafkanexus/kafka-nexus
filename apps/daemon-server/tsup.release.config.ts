import { defineConfig } from "tsup";

// Release bundle: our own workspace packages are inlined; third-party runtime deps (Nest, KafkaJS,
// socket.io, zod, ...) stay external and are installed by npm from the release package.json.
export default defineConfig({
  entry: { main: "src/main.ts" },
  outDir: "release-dist",
  format: ["cjs"],
  platform: "node",
  target: "node22",
  noExternal: [/^@kafka-nexus\//],
  sourcemap: false,
  minify: true, // the published build is not meant to be read; keepNames below preserves class names Nest needs
  outExtension: () => ({ js: ".cjs" }),
  clean: true,
  esbuildOptions(o) {
    o.keepNames = true; // Nest and stack traces rely on class names
  },
});
