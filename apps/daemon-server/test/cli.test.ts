import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { loadConfig } from "../src/config/config";

const CLI = join(__dirname, "../../../scripts/release/kafka-nexus.mjs");
const run = (...a: string[]) => spawnSync(process.execPath, [CLI, ...a], { encoding: "utf8" });

describe("kafka-nexus token create", () => {
  it("generates a token whose hash the daemon accepts, writing a 0600 users file", () => {
    const file = join(mkdtempSync(join(tmpdir(), "nexus-cli-")), "users.json");
    const out = run("token", "create", "--name", "alice", "--role", "viewer", "--file", file);

    expect(out.status).toBe(0);
    const token = /(nx_[A-Za-z0-9_-]+)/.exec(out.stdout)![1]!;
    const users = JSON.parse(readFileSync(file, "utf8"));

    expect(users).toEqual([
      {
        name: "alice",
        role: "viewer",
        tokenHash: `sha256:${createHash("sha256").update(token).digest("hex")}`,
      },
    ]);
    expect(statSync(file).mode & 0o077).toBe(0);
    expect(readFileSync(file, "utf8")).not.toContain(token); // the plaintext token is never stored
    expect(loadConfig({ NEXUS_USERS_FILE: file }).users).toHaveLength(1); // and the daemon can load it

    const second = run("token", "create", "--name", "bob", "--role", "admin", "--file", file);

    expect(second.status).toBe(0);
    expect(JSON.parse(readFileSync(file, "utf8"))).toHaveLength(2);
    expect(run("token", "create", "--name", "alice", "--role", "admin", "--file", file).status).not.toBe(0); // duplicate
  });

  it("prints the entry when no file is given and validates arguments", () => {
    const out = run("token", "create", "--name", "ci", "--role", "operator");

    expect(out.status).toBe(0);
    expect(out.stdout).toContain('"role": "operator"');
    expect(run("token", "create", "--name", "x", "--role", "root").status).not.toBe(0);
    expect(run("token", "create", "--name", "bad name", "--role", "viewer").status).not.toBe(0);
    const bad = join(mkdtempSync(join(tmpdir(), "nexus-cli-")), "u.json");

    writeFileSync(bad, "{not json");
    expect(run("token", "create", "--name", "a", "--role", "viewer", "--file", bad).status).not.toBe(0);
    expect(readFileSync(bad, "utf8")).toBe("{not json"); // refused to clobber a file it couldn't parse
  });

  it("shows help and rejects unknown commands", () => {
    expect(execFileSync(process.execPath, [CLI, "--help"], { encoding: "utf8" })).toContain("token create");
    expect(run("bogus").status).not.toBe(0);
  });
});
