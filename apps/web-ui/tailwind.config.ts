import type { Config } from "tailwindcss";
import preset from "@kafka-nexus/ui-components/tailwind-preset";

export default {
  presets: [preset],
  content: ["./index.html", "./src/**/*.{ts,tsx}", "../../packages/ui-components/src/**/*.{ts,tsx}"],
} satisfies Config;
