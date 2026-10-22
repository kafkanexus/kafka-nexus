// vsce only picks up a LICENSE file from inside the extension folder, while the repository keeps a single copy at
// its root. Copy it in before packaging (the copy is git-ignored, so the two can never drift apart).
import { copyFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
copyFileSync(join(here, "../../../LICENSE"), join(here, "../LICENSE"));
console.log("Copied LICENSE into the extension folder for packaging");
