import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

describe("published entry points load in real Node (not just under a bundler/Vitest)", () => {
  const dist = join(__dirname, "../dist");
  const built = existsSync(join(dist, "index.js")) && existsSync(join(dist, "index.cjs"));

  const run = (args: string[]) =>
    execFileSync(process.execPath, args, { cwd: join(__dirname, ".."), encoding: "utf8" }).trim();

  it.skipIf(!built)("ESM and CJS entries expose the same schemas", () => {
    const esm = run([
      "--input-type=module",
      "-e",
      'const m = await import("./dist/index.js"); console.log(Object.keys(m).sort().join(","))',
    ]);

    const cjs = run(["-e", 'console.log(Object.keys(require("./dist/index.cjs")).sort().join(","))']);

    expect(esm).toBe(cjs);
    expect(esm).toContain("ClusterConfigSchema");
    expect(esm).toContain("WebviewToHostSchema");
  });

  it("dist exists when tests run in CI (build runs first)", () => {
    if (process.env.CI) expect(built).toBe(true);
  });
});
