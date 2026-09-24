import { defineConfig } from "vitest/config";

export default defineConfig({
  esbuild: { tsconfigRaw: { compilerOptions: { experimentalDecorators: true, target: "ES2022" } } },
  test: { include: ["test/**/*.test.ts"], testTimeout: 15_000 },
});
