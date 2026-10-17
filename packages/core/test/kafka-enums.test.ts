import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import * as ours from "../src/kafka-enums.js";

const kafkajs = createRequire(import.meta.url)("kafkajs") as Record<string, Record<string, number>>;

describe("kafka-enums", () => {
  it.each([
    "ConfigResourceTypes",
    "AclResourceTypes",
    "ResourcePatternTypes",
    "AclOperationTypes",
    "AclPermissionTypes",
  ] as const)("%s still equals KafkaJS's own values", (name) => {
    expect(ours[name]).toEqual(kafkajs[name]);
  });
});

// Each case starts a fresh Node process that loads the whole bundle; with turbo running every package's tests at once
// that took over Vitest's default 5 s and failed a local run.
describe(
  "published entry points load in real Node (not just under a bundler/Vitest)",
  { timeout: 30_000 },
  () => {
    const dist = join(__dirname, "../dist");
    const built = existsSync(join(dist, "index.js")) && existsSync(join(dist, "index.cjs"));

    const run = (args: string[]) =>
      execFileSync(process.execPath, args, { cwd: join(__dirname, ".."), encoding: "utf8" }).trim();

    it.skipIf(!built)("ESM entry (`import`) exposes the SDK; the testing entry too", () => {
      const out = run([
        "--input-type=module",
        "-e",
        'const c = await import("./dist/index.js"); const t = await import("./dist/testing.js"); console.log(typeof c.KafkaClientManager, typeof c.AdminService, typeof c.toNexusError, typeof t.FakeKafkaCluster)',
      ]);

      expect(out).toBe("function function function function");
    });

    it.skipIf(!built)("CJS entry (`require`) exposes the SDK", () => {
      const out = run([
        "-e",
        'const c = require("./dist/index.cjs"); const t = require("./dist/testing.cjs"); console.log(typeof c.KafkaClientManager, typeof c.ProducerService, typeof t.FakeKafkaCluster)',
      ]);

      expect(out).toBe("function function function");
    });

    it("dist exists when tests run in CI (build runs first)", () => {
      if (process.env.CI) expect(built).toBe(true);
    });
  },
);
