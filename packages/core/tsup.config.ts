import { defineConfig } from "tsup";

export default defineConfig({
  entry: { index: "src/index.ts", testing: "src/testing/index.ts" },
  format: ["esm", "cjs"],
  dts: true,
  clean: true,
  sourcemap: true,
  target: "es2022",
  // Keep the workspace contracts and kafkajs external: consumers resolve a single copy.
  external: ["kafkajs", "zod", "@kafka-nexus/shared-dto"],
});
