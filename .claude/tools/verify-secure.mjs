#!/usr/bin/env node
/**
 * EXTERNAL INFRASTRUCTURE VALIDATION against a SECURED Kafka: for each security setup it starts the built
 * daemon, then either runs the full verify-daemon suite (success cases) or asserts the right structured error
 * (failure cases: wrong password, untrusted TLS, missing permissions).
 *
 *   ./docker/secure/gen-certs.sh && docker compose -f docker/secure/compose.yml up -d && ./docker/secure/setup.sh
 *   pnpm build && node .claude/tools/verify-secure.mjs
 */
import { spawn, spawnSync } from "node:child_process";
import { createServer } from "node:http";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "../..");
const CA = join(root, "docker/secure/certs/ca.pem");
const TOKEN = "verify-secure-token-0123456789";
let port = 4300;
const results = [];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function withDaemon(clusterEnv, fn) {
  const p = port++;
  const child = spawn("node", ["dist/main.js"], {
    cwd: join(root, "apps/daemon-server"),
    env: {
      ...process.env,
      NEXUS_PORT: String(p),
      NEXUS_API_TOKEN: TOKEN,
      NEXUS_METRICS_INTERVAL_MS: "0",
      ...clusterEnv,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let log = "";
  child.stdout.on("data", (d) => (log += d));
  child.stderr.on("data", (d) => (log += d));
  const base = `http://127.0.0.1:${p}`;
  try {
    for (let i = 0; i < 40; i++) {
      try {
        if ((await fetch(`${base}/api/health`)).ok) break;
      } catch {
        /* starting */
      }
      await sleep(250);
    }
    return await fn(base, () => log);
  } finally {
    child.kill("SIGTERM");
    await sleep(300);
  }
}
const api = async (base, path) => {
  const r = await fetch(`${base}/api${path}`, { headers: { authorization: `Bearer ${TOKEN}` } });
  return { status: r.status, body: await r.json() };
};
const apiPost = async (base, path, body) => {
  const r = await fetch(`${base}/api${path}`, {
    method: "POST",
    headers: { authorization: `Bearer ${TOKEN}`, "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: r.status, body: await r.json() };
};

function scenarioSuccess(name, env, verifyEnv) {
  return async () => {
    await withDaemon(env, async (base, log) => {
      const r = spawnSync("node", [".claude/tools/verify-daemon.mjs"], {
        cwd: root,
        env: { ...process.env, NEXUS_URL: base, NEXUS_API_TOKEN: TOKEN, ...verifyEnv },
        encoding: "utf8",
        timeout: 240_000,
      });
      const lines = r.stdout.split("\n").filter((l) => /✔|✘|checks passed/.test(l));
      console.log(lines.map((l) => `    ${l.trim()}`).join("\n"));
      if (r.status !== 0) throw new Error(`verify-daemon failed for ${name}\n${log().slice(-1500)}`);
    });
  };
}

const ssl = { KAFKA_SSL_CA_FILE: CA };
const scenarios = [
  [
    "SASL_SSL + SCRAM-SHA-512 (admin, full suite incl. ACLs)",
    scenarioSuccess(
      "scram512",
      {
        KAFKA_BROKERS: "localhost:9093",
        KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
        KAFKA_SASL_MECHANISM: "scram-sha-512",
        KAFKA_SASL_USERNAME: "admin",
        KAFKA_SASL_PASSWORD: "admin-secret",
        ...ssl,
      },
      {
        KAFKA_BROKERS: "localhost:9093",
        VERIFY_SECURITY: "SASL_SSL",
        VERIFY_SASL_MECHANISM: "scram-sha-512",
        VERIFY_SASL_USERNAME: "admin",
        VERIFY_SASL_PASSWORD: "admin-secret",
        VERIFY_CA_FILE: CA,
        VERIFY_ACL: "1",
      },
    ),
  ],
  [
    "SASL_SSL + PLAIN (admin)",
    scenarioSuccess(
      "plain",
      {
        KAFKA_BROKERS: "localhost:9093",
        KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
        KAFKA_SASL_MECHANISM: "plain",
        KAFKA_SASL_USERNAME: "admin",
        KAFKA_SASL_PASSWORD: "admin-secret",
        ...ssl,
      },
      {
        KAFKA_BROKERS: "localhost:9093",
        VERIFY_SECURITY: "SASL_SSL",
        VERIFY_SASL_MECHANISM: "plain",
        VERIFY_SASL_USERNAME: "admin",
        VERIFY_SASL_PASSWORD: "admin-secret",
        VERIFY_CA_FILE: CA,
      },
    ),
  ],
  [
    "SASL_PLAINTEXT + SCRAM-SHA-256 (admin)",
    scenarioSuccess(
      "scram256-plaintext",
      {
        KAFKA_BROKERS: "localhost:9094",
        KAFKA_SECURITY_PROTOCOL: "SASL_PLAINTEXT",
        KAFKA_SASL_MECHANISM: "scram-sha-256",
        KAFKA_SASL_USERNAME: "admin",
        KAFKA_SASL_PASSWORD: "admin-secret",
      },
      {
        KAFKA_BROKERS: "localhost:9094",
        VERIFY_SECURITY: "SASL_PLAINTEXT",
        VERIFY_SASL_MECHANISM: "scram-sha-256",
        VERIFY_SASL_USERNAME: "admin",
        VERIFY_SASL_PASSWORD: "admin-secret",
      },
    ),
  ],
  [
    "SASL_PLAINTEXT + OAUTHBEARER via OAuth2 client credentials (mock IdP, full suite)",
    async () => {
      // Kafka's unsecured validator accepts unsigned JWTs: {"alg":"none"}.<claims>.
      const b64 = (o) => Buffer.from(JSON.stringify(o)).toString("base64url");
      let tokenRequests = 0;
      let sawBasicAuth = false;
      const idp = createServer((req, res) => {
        tokenRequests++;
        sawBasicAuth = (req.headers.authorization ?? "").startsWith("Basic ");
        const now = Math.floor(Date.now() / 1000);
        res.setHeader("content-type", "application/json");
        res.end(
          JSON.stringify({
            access_token: `${b64({ alg: "none" })}.${b64({ sub: "admin", iat: now, exp: now + 3600, scope: "kafka" })}.`,
            token_type: "Bearer",
            expires_in: 3600,
          }),
        );
      });
      await new Promise((r) => idp.listen(0, "127.0.0.1", r));
      const idpPort = idp.address().port;
      try {
        const cluster = {
          id: "oauth",
          bootstrapServers: ["localhost:9094"],
          securityProtocol: "SASL_PLAINTEXT",
          sasl: {
            mechanism: "oauthbearer",
            tokenEndpoint: `http://127.0.0.1:${idpPort}/token`,
            clientId: "nexus",
            clientSecret: "client-secret-value",
            scope: "kafka",
          },
        };
        await scenarioSuccess(
          "oauth",
          { NEXUS_CLUSTERS: JSON.stringify([cluster]) },
          {
            KAFKA_BROKERS: "localhost:9094",
            VERIFY_SECURITY: "SASL_PLAINTEXT",
            VERIFY_SASL_MECHANISM: "scram-sha-256",
            VERIFY_SASL_USERNAME: "admin",
            VERIFY_SASL_PASSWORD: "admin-secret",
          },
        )();
        if (tokenRequests < 1) throw new Error("the daemon never asked the identity provider for a token");
        if (!sawBasicAuth) throw new Error("token request did not use client authentication");
        console.log(
          `    ✔ Kafka accepted the OAuth bearer token; ${tokenRequests} token request(s) to the IdP (cached afterwards)`,
        );
      } finally {
        idp.close();
      }
    },
  ],
  [
    "Wrong password → AUTHENTICATION_FAILED, password never exposed",
    async () => {
      await withDaemon(
        {
          KAFKA_BROKERS: "localhost:9093",
          KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
          KAFKA_SASL_MECHANISM: "scram-sha-512",
          KAFKA_SASL_USERNAME: "admin",
          KAFKA_SASL_PASSWORD: "definitely-wrong-password",
          ...ssl,
        },
        async (base, log) => {
          const health = await api(base, "/health");
          if (health.body.data.status !== "down") throw new Error(`health=${health.body.data.status}`);
          const status = await api(base, "/clusters/default/status");
          if (status.body.data.error?.code !== "AUTHENTICATION_FAILED")
            throw new Error(`status error=${JSON.stringify(status.body.data.error)}`);
          const topics = await api(base, "/topics");
          if (topics.status !== 502 || topics.body.error.code !== "AUTHENTICATION_FAILED")
            throw new Error(`topics=${topics.status} ${JSON.stringify(topics.body)}`);
          const everything = JSON.stringify([health, status, topics]) + log();
          if (everything.includes("definitely-wrong-password"))
            throw new Error("PASSWORD LEAKED into an API response or the daemon log");
          console.log(
            "    ✔ health=down, status/topics report AUTHENTICATION_FAILED, password absent from responses and logs",
          );
        },
      );
    },
  ],
  [
    "Untrusted TLS certificate (no CA configured) → BROKER_UNAVAILABLE with a TLS explanation",
    async () => {
      await withDaemon(
        {
          KAFKA_BROKERS: "localhost:9093",
          KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
          KAFKA_SASL_MECHANISM: "scram-sha-512",
          KAFKA_SASL_USERNAME: "admin",
          KAFKA_SASL_PASSWORD: "admin-secret",
        },
        async (base) => {
          const status = (await api(base, "/clusters/default/status")).body.data;
          if (status.state !== "unavailable") throw new Error(`state=${status.state}`);
          if (!/certificate|self.signed|unable to verify|TLS|SSL/i.test(status.error?.message ?? ""))
            throw new Error(`error did not explain the TLS problem: ${JSON.stringify(status.error)}`);
          console.log(`    ✔ ${status.error.code}: ${status.error.message.slice(0, 90)}`);
        },
      );
    },
  ],
  [
    "Authenticated but not authorized (alice, no ACLs) → AUTHORIZATION_FAILED",
    async () => {
      await withDaemon(
        {
          KAFKA_BROKERS: "localhost:9093",
          KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
          KAFKA_SASL_MECHANISM: "scram-sha-512",
          KAFKA_SASL_USERNAME: "alice",
          KAFKA_SASL_PASSWORD: "alice-secret",
          ...ssl,
        },
        async (base) => {
          const health = await api(base, "/health");
          if (health.body.data.status !== "ok")
            throw new Error(`login should succeed, health=${health.body.data.status}`);
          const create = await apiPost(base, "/topics", { name: `alice-denied-${Date.now() % 100000}` });
          if (create.status !== 403 || create.body.error.code !== "AUTHORIZATION_FAILED")
            throw new Error(`create=${create.status} ${JSON.stringify(create.body)}`);
          console.log(
            `    ✔ login ok; creating a topic → 403 AUTHORIZATION_FAILED (${create.body.error.details?.kafkaType ?? "?"})`,
          );
        },
      );
    },
  ],
];

for (const [name, run] of scenarios) {
  console.log(`\n▶ ${name}`);
  try {
    await run();
    results.push([true, name]);
  } catch (err) {
    console.log(`    ✘ ${err.message}`);
    results.push([false, name]);
  }
}
const bad = results.filter((r) => !r[0]);
console.log(`\n${results.length - bad.length}/${results.length} secured-cluster scenarios passed`);
process.exit(bad.length ? 1 : 0);
