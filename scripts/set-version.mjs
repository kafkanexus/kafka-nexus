#!/usr/bin/env node
/**
 * Sets one version everywhere: every workspace package.json and the daemon's reported version.
 *   node scripts/set-version.mjs 0.2.0        (also: pnpm release:version 0.2.0)
 * Then update CHANGELOG.md, commit, and tag `v0.2.0`; the release workflow does the rest.
 */
import { readFileSync, readdirSync, existsSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const version = process.argv[2];
if (!version || !/^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/.test(version)) {
  console.error("Usage: node scripts/set-version.mjs <semver>   e.g. 0.2.0 or 1.0.0-rc.1");
  process.exit(2);
}

const files = ["package.json", "e2e/package.json"];
for (const dir of ["apps", "packages"]) {
  for (const name of readdirSync(join(root, dir)))
    if (existsSync(join(root, dir, name, "package.json"))) files.push(`${dir}/${name}/package.json`);
}
for (const f of files) {
  const p = join(root, f);
  const json = JSON.parse(readFileSync(p, "utf8"));
  json.version = version;
  writeFileSync(p, `${JSON.stringify(json, null, 2)}\n`);
  console.log(`  ${f} → ${version}`);
}
const metrics = join(root, "apps/daemon-server/src/metrics/metrics.service.ts");
const src = readFileSync(metrics, "utf8");
const next = src.replace(
  /export const DAEMON_VERSION = "[^"]+";/,
  `export const DAEMON_VERSION = "${version}";`,
);
if (next === src && !src.includes(`"${version}"`)) {
  console.error("Could not update DAEMON_VERSION in metrics.service.ts");
  process.exit(1);
}
writeFileSync(metrics, next);
console.log(
  `  DAEMON_VERSION → ${version}\nDone. Run pnpm format && pnpm build && pnpm test, update CHANGELOG.md, then tag v${version}.`,
);
