# Development

## Prerequisites

Node.js **22** (`.nvmrc`; if your default is older: `nvm use`), pnpm **9** (`corepack enable`), and Docker if you want a local Kafka or the real-Kafka checks.

```bash
pnpm install
docker compose -f docker-compose.dev.yml up -d     # Kafka on localhost:9092
pnpm dev                                            # daemon :4000, dashboard :5173, extension watch
```

## Repository layout

```
apps/
  daemon-server/     NestJS: REST, Socket.IO, auth, audit, history, /metrics
  web-ui/            React dashboard (Vite, Tailwind, React Query)
  vscode-extension/  extension host + webview bridge
packages/
  shared-dto/        Zod contracts and protocols
  core/              all Kafka code + fake broker (@kafka-nexus/core/testing)
  ui-components/     presentational React components
  config/            shared tsconfig presets
e2e/                 Playwright end-to-end tests
docker/              secured, multi-broker and Schema Registry test clusters
docs/                this documentation (+ generated openapi.json, screenshots)
scripts/             release packaging, versioning, OpenAPI generation
.claude/             Claude Code agents, skills, tools, hooks
```

See [Architecture](architecture.md) for the dependency rules (enforced by lint and CI).

## Everyday commands

| Command                                              | What it does                                                                                                                                                                                              |
| ---------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `pnpm build`                                         | Build everything (dashboard, packages, daemon, extension).                                                                                                                                                |
| `pnpm test`                                          | All unit/integration tests (Vitest; no Kafka needed).                                                                                                                                                     |
| `pnpm lint` · `pnpm typecheck` · `pnpm format:check` | Static checks. `pnpm format` fixes formatting.                                                                                                                                                            |
| `pnpm check:boundaries`                              | Package dependency rules.                                                                                                                                                                                 |
| `pnpm docs:check`                                    | Fails if `docs/openapi.json` is stale (`pnpm docs:openapi` regenerates it).                                                                                                                               |
| `pnpm e2e`                                           | Browser tests against a real Kafka on `KAFKA_BROKERS` (default `localhost:9092`). Needs `pnpm build` first and Playwright's Chromium (`pnpm --filter @kafka-nexus/e2e exec playwright install chromium`). |
| `pnpm e2e:screens`                                   | Regenerate `docs/images/*.png` from the real UI.                                                                                                                                                          |
| `pnpm release:pack`                                  | Build the npm tarballs into `release/`.                                                                                                                                                                   |

The full gate before you push: `pnpm format:check && pnpm lint && pnpm typecheck && pnpm build && pnpm test` (plus `pnpm docs:check`). A pre-commit hook formats staged files.

## Testing against real Kafka

Unit tests use an in-memory fake broker, which is deterministic but is _not_ Kafka. Anything that depends on real broker behaviour must also pass the real-cluster checks. Each environment lives in `docker/`:

```bash
# 1. plain single node
docker compose -f docker-compose.dev.yml up -d
(cd apps/daemon-server && NEXUS_PORT=4000 node dist/main.js) &
node .claude/tools/verify-daemon.mjs

# 2. secured: SASL_SSL (SCRAM, PLAIN), SASL_PLAINTEXT, OAUTHBEARER, ACLs, wrong password, bad TLS, no permissions
./docker/secure/gen-certs.sh
docker compose -f docker/secure/compose.yml up -d && ./docker/secure/setup.sh
node .claude/tools/verify-secure.mjs

# 3. three brokers: replication, reassignment, broker outage (stops and restarts a container)
docker compose -f docker/cluster/compose.yml up -d
KAFKA_BROKERS=localhost:19092,localhost:19093,localhost:19094 VERIFY_RF=3 \
  VERIFY_STOP_CONTAINER=kafka-nexus-cluster-3 node .claude/tools/verify-daemon.mjs     # (daemon started against the same brokers)

# 4. Schema Registry: Avro, Protobuf, JSON Schema
docker compose -f docker/registry/compose.yml up -d
VERIFY_REGISTRY=http://localhost:8081 node .claude/tools/verify-daemon.mjs             # (daemon started with SCHEMA_REGISTRY_URL)
```

`verify-daemon.mjs` documents every knob (`VERIFY_*`) in its header. CI runs the same scenarios in `.github/workflows/integration.yml`.

## Conventions

- **TypeScript strict** everywhere; no `any`; no `console.*` in runtime code; `import type` for types.
- **Contracts first:** schema in `shared-dto` → core → daemon → clients. Validate all external input with Zod.
- **Nest:** explicit `@Inject(Token)` on every constructor parameter (tests run without decorator metadata).
- **Errors:** throw `NexusError` with a stable code; never ad-hoc error JSON.
- **Secrets:** never log a config object or credential; never put one in `VITE_*`.
- **Every change ships with tests.** Streaming code must prove cleanup. UI work covers loading, empty, error and data states and keyboard paths. If a real broker taught you something, teach it to the fake broker and add a regression test that fails without the fix.
- **Docs are tested:** the docs test fails when a route, env var, error code or WebSocket event is undocumented, or a link is broken. Update `docs/` in the same change.
- Formatting is Prettier (110 columns, double quotes); a hook applies it to files Claude edits.

## Releasing

1. `pnpm release:version 0.2.0` (updates every `package.json` and the version the daemon reports).
2. Update `CHANGELOG.md`, run the full gate, merge to `main`.
3. Tag and push: `git tag v0.2.0 && git push origin v0.2.0`.

The **Release** workflow verifies the tag equals the package version, runs the checks and tests, packs both npm tarballs and the VS Code extension, builds and pushes the Docker image to GHCR, creates a GitHub Release with checksums, and (only if the `NPM_TOKEN` secret is set) publishes to npm.

## CI

| Workflow          | Runs                  | Covers                                                                                                                                                                                    |
| ----------------- | --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ci.yml`          | every push / PR       | boundaries, format, lint, typecheck, build, tests, dependency audit, packaging; browser e2e against a Kafka service; Docker image build + refuses-unauthenticated + healthy compose stack |
| `integration.yml` | main, nightly, manual | secured Kafka, 3-broker cluster (incl. outage), Schema Registry                                                                                                                           |
| `release.yml`     | version tags          | release artifacts, GHCR image, optional npm publish                                                                                                                                       |
| Dependabot        | weekly                | npm and Docker: minor/patch only (majors are manual, see below); GitHub Actions: all versions                                                                                             |

**Major upgrades are manual.** Dependabot proposes minor and patch updates for npm and Docker only: a major (TypeScript, ESLint, Tailwind, Vitest, NestJS, ...) needs code changes a bot cannot make, so its PR would never go green by itself. To take one, run `pnpm up <package>@latest`, fix what breaks, and run the full gate (`pnpm lint && pnpm typecheck && pnpm test && pnpm build`, plus `pnpm e2e` for UI tooling). Keep `@types/node` and the Docker base image on the Node major from `.nvmrc`.

## Working with Claude Code

`CLAUDE.md` is the operating manual; `.claude/agents` (Kafka architect, NestJS, React UI, extension), `.claude/skills` and `.claude/tools` encode the conventions above. Ask Claude to read the relevant skill first (`kafka-semantics` before touching `packages/core`).
