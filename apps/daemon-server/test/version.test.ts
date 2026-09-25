import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { DAEMON_VERSION } from "../src/metrics/metrics.service";

describe("versioning", () => {
  it("the version the daemon reports matches package.json (scripts/set-version.mjs keeps them in sync)", () => {
    const pkg = JSON.parse(readFileSync(join(__dirname, "../package.json"), "utf8")) as { version: string };

    expect(DAEMON_VERSION).toBe(pkg.version);
  });
});
