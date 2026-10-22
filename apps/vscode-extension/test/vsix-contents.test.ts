import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

// What `vsce package` would put into the published .vsix. The .turbo logs of a local build contain the absolute
// paths of the build machine (home directory included), so build debris must never ship, and the licence must.
const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const planted = join(root, ".turbo", "vsix-test-debris.log");
const vsce = join(root, "node_modules", ".bin", "vsce");

let packaged: string[] = [];

beforeAll(() => {
  // A real turbo run leaves logs here; plant one so the check does not depend on whether a build ran first.
  mkdirSync(dirname(planted), { recursive: true });
  writeFileSync(planted, "built in /home/someone/projects/kafka-nexus\n");
  execFileSync(process.execPath, [join(root, "scripts", "copy-license.mjs")], { cwd: root, stdio: "pipe" });

  const listing = execFileSync(vsce, ["ls", "--no-dependencies"], {
    cwd: root,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  });

  packaged = listing
    .split("\n")
    .map((line) => line.trim())
    .filter(Boolean);
});

afterAll(() => {
  rmSync(planted, { force: true });
});

describe("the published .vsix", () => {
  it("ships the licence and the manifest", () => {
    expect(packaged).toContain("LICENSE");
    expect(packaged).toContain("package.json");
  });

  it("does not ship build logs or turbo config", () => {
    expect(packaged.filter((f) => f.startsWith(".turbo/") || f === "turbo.json")).toEqual([]);
  });

  it("does not ship sources, tests, scripts, source maps or tool config", () => {
    const leaked = packaged.filter(
      (f) =>
        /^(src|test|scripts|node_modules)\//.test(f) ||
        /\.map$/.test(f) ||
        /^(tsconfig\.json|tsup\.config\.ts)$/.test(f),
    );

    expect(leaked).toEqual([]);
  });

  it.skipIf(!existsSync(join(root, "dist", "extension.js")))("ships the built extension and webview", () => {
    expect(packaged).toEqual(
      expect.arrayContaining(["dist/extension.js", "dist/webview/webview.js", "dist/webview/webview.css"]),
    );
  });
});
