#!/usr/bin/env node
// Kafka Nexus CLI
//   kafka-nexus [start] [--env-file <path>]
//   kafka-nexus token create --name <user> --role viewer|operator|admin [--file users.json]
import { createHash, randomBytes } from "node:crypto";
import { chmodSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const require = createRequire(import.meta.url);
let version = "dev";
try {
  version = JSON.parse(readFileSync(join(root, "package.json"), "utf8")).version;
} catch {
  /* running from a source checkout */
}
const args = process.argv.slice(2);
const flag = (name) => {
  const i = args.indexOf(name);
  return i === -1 ? undefined : args[i + 1];
};
const fail = (msg, code = 2) => {
  console.error(msg);
  process.exit(code);
};

const HELP = `kafka-nexus ${version}

Usage:
  kafka-nexus [start] [--env-file <path>]
      Run the daemon and dashboard (default). Settings come from environment variables
      (KAFKA_BROKERS, NEXUS_API_TOKEN, NEXUS_USERS_FILE, ...); see the README shipped with this package.

  kafka-nexus token create --name <user> --role viewer|operator|admin [--file users.json]
      Generate an API token for a user. The token is printed ONCE; only its SHA-256 hash is stored.
      With --file, the entry is added to that users file (created with mode 600 if missing).

Options:
  --env-file <path>   Load settings from a .env file (variables already set in the environment win)
  --version, -v       Print the version
  --help, -h          Show this help`;

if (args.includes("--help") || args.includes("-h")) {
  console.log(HELP);
  process.exit(0);
}
if (args.includes("--version") || args.includes("-v")) {
  console.log(version);
  process.exit(0);
}

const cmd = args.find((a, i) => !a.startsWith("-") && args[i - 1] !== "--env-file") ?? "start";

if (cmd === "token") {
  if (args[args.indexOf("token") + 1] !== "create")
    fail("Usage: kafka-nexus token create --name <user> --role <role> [--file users.json]");
  const name = flag("--name");
  const role = flag("--role");
  const file = flag("--file");
  if (!name || !/^[A-Za-z0-9._-]{1,64}$/.test(name))
    fail("--name is required (1-64 characters of A-Z a-z 0-9 . _ -)");
  if (!["viewer", "operator", "admin"].includes(role ?? "")) fail("--role must be viewer, operator or admin");
  const token = `nx_${randomBytes(24).toString("base64url")}`;
  const entry = { name, role, tokenHash: `sha256:${createHash("sha256").update(token).digest("hex")}` };
  if (file) {
    let users = [];
    if (existsSync(file)) {
      try {
        users = JSON.parse(readFileSync(file, "utf8"));
      } catch {
        fail(`${file} is not valid JSON; refusing to overwrite it`);
      }
      if (!Array.isArray(users)) fail(`${file} must contain a JSON array`);
      if (users.some((u) => u.name === name)) fail(`${file} already has a user named "${name}"`);
    }
    users.push(entry);
    writeFileSync(file, `${JSON.stringify(users, null, 2)}\n`, { mode: 0o600 });
    chmodSync(file, 0o600);
    console.log(`Added ${name} (${role}) to ${file}. Restart the daemon to load it.`);
  } else {
    console.log("Add this entry to your users file (NEXUS_USERS_FILE):");
    console.log(JSON.stringify(entry, null, 2));
  }
  console.log(`\nToken for ${name} (shown once, store it safely):\n${token}`);
  process.exit(0);
}

if (cmd !== "start") fail(`Unknown command "${cmd}". Try --help.`);

const envFile = flag("--env-file");
if (args.includes("--env-file")) {
  if (!envFile || !existsSync(envFile)) fail(`--env-file: file not found: ${envFile ?? "(missing)"}`);
  process.loadEnvFile(envFile); // does not override variables already set in the environment
}
process.env.NEXUS_WEB_DIR ??= join(root, "web");
require(join(root, "dist", "main.cjs"));
