#!/usr/bin/env node
/** PostToolUse hook (Write|Edit): run Prettier on the file that was just changed. Failures never block. */
import { readFileSync, existsSync } from "node:fs";
import { spawnSync } from "node:child_process";

let file = "";
try {
  file = String(JSON.parse(readFileSync(0, "utf8")).tool_input?.file_path ?? "");
} catch {
  process.exit(0);
}
if (!file || !existsSync(file) || !/\.(tsx?|jsx?|mjs|cjs|json|md|css|ya?ml)$/.test(file)) process.exit(0);
if (/[\\/](node_modules|dist|coverage)[\\/]|pnpm-lock\.yaml$/.test(file)) process.exit(0);
spawnSync("pnpm", ["exec", "prettier", "--write", "--log-level", "silent", file], {
  cwd: process.env.CLAUDE_PROJECT_DIR ?? process.cwd(),
  stdio: "ignore",
});
process.exit(0);
