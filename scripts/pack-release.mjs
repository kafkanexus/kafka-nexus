#!/usr/bin/env node
/**
 * Builds a self-contained, installable package (`release/kafka-nexus-<version>.tgz`) containing the
 * daemon (bundled), the built web UI and a CLI. Install on any server with Node >= 22:
 *
 *   npm install -g ./kafka-nexus-0.1.0.tgz     # or: npm install --prefix /opt/kafka-nexus ./kafka-nexus-0.1.0.tgz
 *   kafka-nexus start
 *
 * Third-party dependencies are pinned to the exact versions this repo was built and tested with.
 *
 * Also produces `kafka-nexus-<version>-offline.tgz` with every production dependency bundled inside, for servers
 * with no access to an npm registry (npm install --offline ./kafka-nexus-<version>-offline.tgz).
 * Pass --no-offline to skip it (the Docker build does).
 */
import { execFileSync } from "node:child_process";
import {
  chmodSync,
  cpSync,
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const run = (cmd, args, cwd = root) => execFileSync(cmd, args, { cwd, stdio: "inherit" });
const readJson = (p) => JSON.parse(readFileSync(p, "utf8"));

const rootPkg = readJson(join(root, "package.json"));
const daemonDir = join(root, "apps/daemon-server");
const version = process.env.RELEASE_VERSION ?? readJson(join(daemonDir, "package.json")).version;
// RELEASE_DIR redirects the output, which is emptied first. Local CI packs into its scratch directory this way, so
// the tarballs in release/ are left alone.
const out = resolve(root, process.env.RELEASE_DIR ?? "release");
const rel = relative(root, out);
const shown = rel && !rel.startsWith("..") ? rel : out;

console.log("• building workspace packages and web UI");
run("pnpm", ["build"]);
console.log("• bundling the daemon");
run("pnpm", ["exec", "tsup", "--config", "tsup.release.config.ts"], daemonDir);

const stage = join(out, "stage");
rmSync(out, { recursive: true, force: true });
mkdirSync(join(stage, "bin"), { recursive: true });
cpSync(join(daemonDir, "release-dist"), join(stage, "dist"), { recursive: true });
cpSync(join(root, "apps/web-ui/dist"), join(stage, "web"), {
  recursive: true,
  filter: (src) => !src.endsWith(".map"),
});
cpSync(join(root, "scripts/release/kafka-nexus.mjs"), join(stage, "bin/kafka-nexus.mjs"));
chmodSync(join(stage, "bin/kafka-nexus.mjs"), 0o755);
cpSync(join(root, "LICENSE"), join(stage, "LICENSE"));
cpSync(join(root, ".env.example"), join(stage, ".env.example"));

// Exact versions of every third-party runtime dependency, as installed in this workspace.
const declared = new Set();
for (const dir of ["apps/daemon-server", "packages/core", "packages/shared-dto"]) {
  for (const dep of Object.keys(readJson(join(root, dir, "package.json")).dependencies ?? {})) {
    if (!dep.startsWith("@kafka-nexus/")) declared.add(dep);
  }
}
const dependencies = {};
for (const dep of [...declared].sort()) {
  const candidates = [daemonDir, join(root, "packages/core"), join(root, "packages/shared-dto")].map((d) =>
    join(d, "node_modules", dep, "package.json"),
  );
  const found = candidates.find(existsSync);
  if (!found) throw new Error(`cannot resolve installed version of ${dep}; run pnpm install`);
  dependencies[dep] = readJson(found).version;
}

writeFileSync(
  join(stage, "package.json"),
  JSON.stringify(
    {
      name: "kafka-nexus",
      version,
      description:
        "Fast, secure web UI for Apache Kafka: topics, partitions, live message tail with Avro/Protobuf/JSON Schema decoding, consumer lag, configs and ACLs (self-contained daemon + dashboard)",
      license: "UNLICENSED",
      keywords: [
        "kafka",
        "apache-kafka",
        "kafka-ui",
        "kafka-gui",
        "kafka-admin",
        "kafka-manager",
        "kafka-monitoring",
        "consumer-lag",
        "schema-registry",
        "avro",
        "protobuf",
        "observability",
        "dashboard",
      ],
      repository: { type: "git", url: "git+https://github.com/kafkanexus/kafka-nexus.git" },
      homepage: "https://github.com/kafkanexus/kafka-nexus#readme",
      bugs: { url: "https://github.com/kafkanexus/kafka-nexus/issues" },
      publishConfig: { access: "public", tag: "next" },
      bin: { "kafka-nexus": "bin/kafka-nexus.mjs" },
      files: ["bin", "dist", "web", ".env.example", "LICENSE", "README.md"],
      engines: { node: ">=22.0.0" },
      dependencies,
    },
    null,
    2,
  ) + "\n",
);
writeFileSync(
  join(stage, "README.md"),
  `# Kafka Nexus ${version}

Self-contained Kafka dashboard + daemon.

\`\`\`bash
kafka-nexus start --env-file /etc/kafka-nexus.env   # dashboard + API on NEXUS_HOST:NEXUS_PORT (default 127.0.0.1:4000)
\`\`\`

Configure with environment variables (see \`.env.example\`): \`KAFKA_BROKERS\`, \`KAFKA_SECURITY_PROTOCOL\`,
\`KAFKA_SASL_*\`, \`NEXUS_CLUSTERS_FILE\`, and **\`NEXUS_API_TOKEN\`** (required if you bind anywhere other than
loopback). Put it behind an HTTPS reverse proxy. 
`,
);

console.log("• packing");
run("npm", ["pack", "--pack-destination", out], stage);
const tgz = `kafka-nexus-${version}.tgz`;
console.log(`\nCreated ${shown}/${tgz}  (node ${rootPkg.engines.node} required on the server)`);

if (!process.argv.includes("--no-offline")) {
  console.log("• building the offline bundle (production dependencies included)");
  const offlineStage = join(out, "stage-offline");
  const tmpOut = join(out, "offline-tmp");
  mkdirSync(tmpOut, { recursive: true });
  cpSync(stage, offlineStage, { recursive: true });
  const pkg = readJson(join(offlineStage, "package.json"));
  pkg.bundleDependencies = Object.keys(pkg.dependencies);
  writeFileSync(join(offlineStage, "package.json"), JSON.stringify(pkg, null, 2) + "\n");
  // Optional native accelerators (bufferutil, utf-8-validate) are skipped: ws falls back to pure JS.
  run(
    "npm",
    [
      "install",
      "--omit=dev",
      "--omit=optional",
      "--ignore-scripts",
      "--no-audit",
      "--no-fund",
      "--no-package-lock",
    ],
    offlineStage,
  );
  run("npm", ["pack", "--pack-destination", tmpOut], offlineStage);
  renameSync(join(tmpOut, tgz), join(out, `kafka-nexus-${version}-offline.tgz`));
  rmSync(tmpOut, { recursive: true, force: true });
  rmSync(offlineStage, { recursive: true, force: true });
  console.log(`Created ${shown}/kafka-nexus-${version}-offline.tgz (self-contained; no registry needed)`);
}
