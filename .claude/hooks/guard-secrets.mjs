#!/usr/bin/env node
/**
 * PreToolUse hook (Write|Edit). Blocks edits that would put credentials into the repo:
 *  - writing to .env / .env.* files other than .env.example
 *  - content containing private key blocks or hard-coded SASL/registry passwords
 * Exit code 2 = block; the message on stderr is shown to Claude.
 */
import { readFileSync } from "node:fs";
import { basename } from "node:path";

let input;
try {
  input = JSON.parse(readFileSync(0, "utf8"));
} catch {
  process.exit(0); // never break the session because of a malformed hook payload
}
const ti = input.tool_input ?? {};
const file = String(ti.file_path ?? "");
const content = String(ti.content ?? ti.new_string ?? "");
const name = basename(file);

if (/^\.env(\..+)?$/.test(name) && name !== ".env.example") {
  console.error(
    `Blocked: ${name} may hold real credentials. Edit .env.example for documentation; the operator owns .env.`,
  );
  process.exit(2);
}
const patterns = [
  [/-----BEGIN (?:RSA |EC |OPENSSH |ENCRYPTED )?PRIVATE KEY-----/, "a private key block"],
  [
    /(?:sasl|kafka|registry)[\w.]*password["']?\s*[:=]\s*["'][^"'\s${][^"']{3,}["']/i,
    "a hard-coded SASL/registry password",
  ],
];
const isTest = /\.test\.[tj]sx?$|\/test\/|\/testing\//.test(file) || file.includes(".claude/hooks/");
if (!isTest) {
  for (const [re, what] of patterns) {
    if (re.test(content)) {
      console.error(
        `Blocked: this edit to ${name} appears to contain ${what}. Read secrets from environment/config instead.`,
      );
      process.exit(2);
    }
  }
}
