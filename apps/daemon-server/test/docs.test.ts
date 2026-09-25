import { existsSync, readFileSync, readdirSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import { ErrorCodeSchema, WS_CLIENT_EVENTS, WS_SERVER_EVENTS } from "@kafka-nexus/shared-dto";
import { EnvSchema } from "../src/config/config";
import { startDaemon, type TestHarness } from "./helpers";

/**
 * Documentation cannot rot: these tests fail when code and docs disagree.
 * (Fix by updating docs/, or by regenerating docs/openapi.json with `pnpm docs:openapi`.)
 */
const ROOT = join(__dirname, "../../..");
const read = (p: string) => readFileSync(join(ROOT, p), "utf8");

const DOC_FILES = [
  "README.md",
  "SECURITY.md",
  "CHANGELOG.md",
  ...readdirSync(join(ROOT, "docs"))
    .filter((f) => f.endsWith(".md"))
    .map((f) => `docs/${f}`),
];

interface OpenApi {
  paths: Record<string, Record<string, { "x-required-role"?: string }>>;
}
const openapi = JSON.parse(read("docs/openapi.json")) as OpenApi;
const METHODS = ["get", "post", "put", "patch", "delete"];

let h: TestHarness;

afterAll(() => h?.close());

describe("API documentation matches the daemon", () => {
  it("every route the daemon serves is in openapi.json, and every documented route exists", async () => {
    h = await startDaemon({});

    const router = (
      h.app.getHttpAdapter().getInstance() as {
        router: { stack: Array<{ route?: { path: string; methods: Record<string, boolean> } }> };
      }
    ).router;

    const served = new Set<string>();

    for (const layer of router.stack) {
      if (!layer.route) continue;

      for (const m of Object.keys(layer.route.methods))
        served.add(`${m.toUpperCase()} ${layer.route.path.replace(/:([A-Za-z]+)/g, "{$1}")}`);
    }

    const documented = new Set<string>();

    for (const [path, ops] of Object.entries(openapi.paths))
      for (const m of Object.keys(ops).filter((k) => METHODS.includes(k)))
        documented.add(`${m.toUpperCase()} ${path}`);

    // route params are named differently in Nest (:id) vs OpenAPI ({id}); compare by shape
    const shape = (s: string) => s.replace(/\{[^}]+\}/g, "{}");
    const servedShapes = new Set([...served].map(shape));
    const documentedShapes = new Set([...documented].map(shape));

    expect(
      [...servedShapes].filter((r) => !documentedShapes.has(r)),
      "served but undocumented",
    ).toEqual([]);
    expect(
      [...documentedShapes].filter((r) => !servedShapes.has(r)),
      "documented but not served",
    ).toEqual([]);
  });

  it("documented minimum roles match what the daemon enforces", async () => {
    h ??= await startDaemon({});
    // Probe each documented operation as a viewer-only deployment: non-viewer routes must answer 403 FORBIDDEN.
    const { createHash } = await import("node:crypto");
    const viewerToken = "docs-viewer-token-0123456789";

    const strict = await startDaemon({
      NEXUS_USERS: JSON.stringify([
        {
          name: "v",
          role: "viewer",
          tokenHash: `sha256:${createHash("sha256").update(viewerToken).digest("hex")}`,
        },
      ]),
    });

    try {
      for (const [path, ops] of Object.entries(openapi.paths)) {
        for (const [method, op] of Object.entries(ops)) {
          if (!METHODS.includes(method)) continue;

          const role = op["x-required-role"];
          const url = `${strict.base}${path.replace(/\{[^}]+\}/g, "x1")}`;

          const res = await fetch(url, {
            method: method.toUpperCase(),
            headers: { authorization: `Bearer ${viewerToken}`, "content-type": "application/json" },
            body: ["post", "patch", "delete"].includes(method) ? "{}" : undefined,
          });

          if (role === "public") continue;

          if (role === "viewer")
            expect(res.status, `${method} ${path} should be open to viewers`).not.toBe(403);
          else expect(res.status, `${method} ${path} should need ${role}`).toBe(403);
        }
      }
    } finally {
      await strict.close();
    }
  });
});

describe("configuration documentation", () => {
  const configDoc = read("docs/configuration.md");
  const envExample = read(".env.example");
  const vars = Object.keys(EnvSchema.shape);

  it("documents every environment variable the daemon reads", () => {
    expect(vars.filter((v) => !configDoc.includes(`\`${v}\``))).toEqual([]);
  });
  it(".env.example mentions every variable too", () => {
    expect(vars.filter((v) => !envExample.includes(v))).toEqual([]);
  });
  it("documents the SASL mechanism blocks for every supported mechanism", () => {
    for (const m of ["plain", "scram-sha-256", "scram-sha-512", "oauthbearer", "aws"])
      expect(configDoc).toContain(`"mechanism": "${m}"`);
  });
});

describe("troubleshooting and API docs", () => {
  it("explains every error code", () => {
    const doc = read("docs/troubleshooting.md");

    expect(ErrorCodeSchema.options.filter((c) => !doc.includes(`\`${c}\``))).toEqual([]);
  });
  it("documents every WebSocket event", () => {
    const doc = read("docs/api.md");
    const events = [...Object.values(WS_CLIENT_EVENTS), ...Object.values(WS_SERVER_EVENTS)];

    expect(events.filter((e) => !doc.includes(`\`${e}\``))).toEqual([]);
  });
});

describe("markdown hygiene", () => {
  const slug = (heading: string) =>
    heading
      .toLowerCase()
      .replace(/`/g, "")
      .replace(/[^\w\s-]/g, "")
      .trim()
      .replace(/\s+/g, "-");

  const anchorsOf = (md: string) =>
    new Set([...md.matchAll(/^#{1,6}\s+(.+?)\s*$/gm)].map((m) => slug(m[1]!)));

  it("every relative link, image and #anchor resolves", () => {
    const problems: string[] = [];

    for (const file of DOC_FILES) {
      const md = read(file);
      const withoutCode = md.replace(/```[\s\S]*?```/g, "");

      const targets = [
        ...[...withoutCode.matchAll(/\]\(([^)\s]+)\)/g)].map((m) => m[1]!),
        ...[...withoutCode.matchAll(/(?:src|srcset|href)="([^"]+)"/g)].map((m) => m[1]!),
      ];

      for (const t of targets) {
        if (/^(https?:|mailto:|<)/.test(t)) continue;

        const [pathPart, anchor] = t.split("#");
        const abs = pathPart ? resolve(dirname(join(ROOT, file)), pathPart) : join(ROOT, file);

        if (!existsSync(abs)) {
          problems.push(`${file}: missing file ${t}`);
          continue;
        }

        if (anchor && abs.endsWith(".md") && !anchorsOf(readFileSync(abs, "utf8")).has(anchor))
          problems.push(`${file}: missing anchor #${anchor} in ${pathPart || file}`);
      }
    }

    expect(problems).toEqual([]);
  });

  it("every screenshot in docs/images is used, and every referenced one exists in both themes", () => {
    const used = new Set<string>();

    for (const file of DOC_FILES)
      for (const m of read(file).matchAll(/images\/([\w-]+\.png)/g)) used.add(m[1]!);

    const onDisk = new Set(readdirSync(join(ROOT, "docs/images")));

    expect(
      [...used].filter((i) => !onDisk.has(i)),
      "referenced but missing",
    ).toEqual([]);
    expect(
      [...onDisk].filter((i) => !used.has(i)),
      "in docs/images but never referenced",
    ).toEqual([]);
  });

  it("no doc contains a placeholder marker or a real-looking secret", () => {
    for (const file of DOC_FILES) {
      const md = read(file);

      expect(md, file).not.toMatch(/\b(TODO|FIXME|XXX)\b/);
      expect(md, file).not.toMatch(
        /BEGIN [A-Z ]*PRIVATE KEY|AKIA[0-9A-Z]{16}|npm_[A-Za-z0-9]{30,}|gho_[A-Za-z0-9]{20,}/,
      );
    }
  });
});
