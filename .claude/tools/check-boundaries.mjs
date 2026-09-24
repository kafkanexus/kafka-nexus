#!/usr/bin/env node
/**
 * Verifies the workspace dependency graph against Kafka Nexus's package boundaries:
 *
 *   shared-dto → core → daemon-server
 *   shared-dto → web-ui ← ui-components
 *   shared-dto → vscode-extension        (talks to the daemon over REST/WebSocket only)
 *
 * and that no Kafka client library leaks outside core. Run: node .claude/tools/check-boundaries.mjs
 */
import { readFileSync, readdirSync, existsSync } from "node:fs";
import { join } from "node:path";

const root = new URL("../../", import.meta.url).pathname;
const ALLOWED = {
  "@kafka-nexus/config": [],
  "@kafka-nexus/shared-dto": [],
  "@kafka-nexus/core": ["@kafka-nexus/shared-dto"],
  "@kafka-nexus/ui-components": ["@kafka-nexus/shared-dto"],
  "@kafka-nexus/daemon-server": ["@kafka-nexus/core", "@kafka-nexus/shared-dto"],
  "@kafka-nexus/web-ui": ["@kafka-nexus/shared-dto", "@kafka-nexus/ui-components"],
  "kafka-nexus-vscode": ["@kafka-nexus/shared-dto"],
  // Test harness: seeds data through core and drives the built apps; nothing depends on it.
  "@kafka-nexus/e2e": ["@kafka-nexus/core", "@kafka-nexus/shared-dto"],
};
const DEV_OK = new Set(["@kafka-nexus/config"]);
const KAFKA_CLIENTS = ["kafkajs", "@confluentinc/kafka-javascript", "node-rdkafka"];
const KAFKA_OWNERS = new Set(["@kafka-nexus/core"]);

const problems = [];
for (const dir of ["apps", "packages", "."]) {
  for (const name of readdirSync(join(root, dir))) {
    const file = join(root, dir, name, "package.json");
    if (!existsSync(file)) continue;
    const pkg = JSON.parse(readFileSync(file, "utf8"));
    const allowed = ALLOWED[pkg.name];
    if (!allowed) {
      problems.push(
        `${dir}/${name}: package "${pkg.name}" is not in the boundary map (update .claude/tools/check-boundaries.mjs)`,
      );
      continue;
    }
    for (const section of ["dependencies", "devDependencies", "peerDependencies"]) {
      for (const dep of Object.keys(pkg[section] ?? {})) {
        if (dep.startsWith("@kafka-nexus/") && !allowed.includes(dep) && !DEV_OK.has(dep)) {
          problems.push(`${pkg.name} must not depend on ${dep} (${section})`);
        }
        if (KAFKA_CLIENTS.includes(dep) && !KAFKA_OWNERS.has(pkg.name)) {
          problems.push(
            `${pkg.name} must not depend on ${dep}; Kafka clients belong in @kafka-nexus/core only`,
          );
        }
      }
    }
  }
}
if (problems.length) {
  console.error("Package boundary violations:\n - " + problems.join("\n - "));
  process.exit(1);
}
console.log("Package boundaries OK");
