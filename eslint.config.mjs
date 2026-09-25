import js from "@eslint/js";
import tseslint from "typescript-eslint";
import reactHooks from "eslint-plugin-react-hooks";
import globals from "globals";
import stylistic from "@stylistic/eslint-plugin";

// Adapted from PulseHook: static checks that keep secrets out of logs.
const SECRET_KEYS =
  "^(password|passphrase|secret|apiKey|token|apiToken|accessToken|bearerToken|authorization|privateKey|key|cert|sasl|ssl|clusterConfig|config)$";

const restrict = (patterns, message) => ({
  "no-restricted-imports": ["error", { patterns: patterns.map((group) => ({ group: [group], message })) }],
});

export default tseslint.config(
  {
    ignores: [
      "**/dist/**",
      "**/node_modules/**",
      "**/coverage/**",
      "**/.turbo/**",
      "**/*.config.*",
      ".claude/**",
    ],
  },
  js.configs.recommended,
  ...tseslint.configs.recommended,
  {
    languageOptions: { globals: { ...globals.node, ...globals.es2022 } },
    rules: {
      "no-console": "error",
      "@typescript-eslint/no-explicit-any": "error",
      "@typescript-eslint/no-unused-vars": [
        "error",
        { argsIgnorePattern: "^_", varsIgnorePattern: "^_", caughtErrorsIgnorePattern: "^_" },
      ],
      "@typescript-eslint/consistent-type-imports": ["error", { fixStyle: "inline-type-imports" }],
      "no-restricted-syntax": [
        "error",
        {
          selector: `CallExpression[callee.property.name=/^(debug|info|warn|error)$/] > ObjectExpression > Property[key.name=/${SECRET_KEYS}/]`,
          message:
            "Do not log credentials or whole cluster configs. Log identifiers (cluster id, topic) instead.",
        },
      ],
    },
  },
  {
    // Blank-line rhythm: readability convention, auto-fixable with `eslint --fix`.
    plugins: { "@stylistic": stylistic },
    rules: {
      "@stylistic/padding-line-between-statements": [
        "error",
        {
          blankLine: "always",
          prev: "*",
          next: ["return", "throw", "try", "if", "for", "while", "switch", "class", "export"],
        },
        { blankLine: "always", prev: ["const", "let", "var"], next: "*" },
        { blankLine: "any", prev: ["const", "let", "var"], next: ["const", "let", "var"] },
        { blankLine: "always", prev: "directive", next: "*" },
        { blankLine: "any", prev: "directive", next: "directive" },
        { blankLine: "always", prev: "import", next: "*" },
        { blankLine: "any", prev: "import", next: "import" },
        // Later entries win: multi-line declarations get air even next to other declarations.
        { blankLine: "always", prev: "*", next: ["multiline-const", "multiline-let"] },
        { blankLine: "always", prev: ["multiline-const", "multiline-let"], next: "*" },
        // Anything that ends in `}` or is a single-line control statement (`if (x) break;`) is followed by a blank line.
        {
          blankLine: "always",
          prev: ["block-like", "if", "for", "while", "do", "switch", "try", "function", "class"],
          next: "*",
        },
      ],
    },
  },
  {
    files: ["apps/web-ui/**/*.{ts,tsx}", "packages/ui-components/**/*.{ts,tsx}"],
    plugins: { "react-hooks": reactHooks },
    languageOptions: { globals: { ...globals.browser } },
    rules: reactHooks.configs.recommended.rules,
  },
  // ---- Package boundaries (also enforced on package.json deps by .claude/tools/check-boundaries.mjs) ----
  {
    files: [
      "packages/shared-dto/**/*.ts",
      "packages/ui-components/**/*.{ts,tsx}",
      "apps/web-ui/**/*.{ts,tsx}",
      "apps/vscode-extension/**/*.ts",
    ],
    rules: restrict(
      ["kafkajs", "@kafka-nexus/core", "@kafka-nexus/core/*", "@nestjs/*"],
      "Kafka/Nest implementation details stay in packages/core and apps/daemon-server; talk to the daemon and use @kafka-nexus/shared-dto.",
    ),
  },
  {
    files: ["packages/core/**/*.ts"],
    rules: restrict(
      ["@nestjs/*", "react", "react-dom", "@kafka-nexus/ui-components", "@kafka-nexus/daemon-server"],
      "core is framework-agnostic: it may depend only on shared-dto and kafkajs.",
    ),
  },
  {
    files: ["apps/daemon-server/**/*.ts"],
    rules: restrict(
      ["kafkajs", "react", "react-dom", "@kafka-nexus/ui-components"],
      "The daemon reaches Kafka only through @kafka-nexus/core.",
    ),
  },
  {
    // Nest resolves constructor injection via explicit @Inject tokens; value imports are required for classes.
    files: ["apps/daemon-server/src/**/*.ts"],
    rules: { "@typescript-eslint/consistent-type-imports": "off" },
  },
  {
    files: ["**/*.test.{ts,tsx}", "**/test/**/*.{ts,tsx}", "packages/core/src/testing/**/*.ts"],
    rules: {
      "@typescript-eslint/no-explicit-any": "off",
      "@typescript-eslint/no-non-null-assertion": "off",
      "no-restricted-syntax": "off",
    },
  },
);
