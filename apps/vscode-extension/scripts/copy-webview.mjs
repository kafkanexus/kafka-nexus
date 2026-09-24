// Copies the built dashboard webview (apps/web-ui/dist-webview) into dist/webview for packaging.
import { cpSync, existsSync, mkdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const src = join(here, "../../web-ui/dist-webview");
const dest = join(here, "../dist/webview");
for (const f of ["webview.js", "webview.css"]) {
  if (!existsSync(join(src, f))) {
    console.error(
      `Missing ${join(src, f)}. Build the web UI webview first: pnpm --filter @kafka-nexus/web-ui build:webview`,
    );
    process.exit(1);
  }
}
mkdirSync(dest, { recursive: true });
for (const f of ["webview.js", "webview.css"]) cpSync(join(src, f), join(dest, f));
console.log("Copied dashboard webview into dist/webview");
