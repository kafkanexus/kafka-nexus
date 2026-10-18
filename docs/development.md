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
| `pnpm e2e:screens`                                   | Regenerate `docs/images/*.png` from the real UI against a Kafka you started (`make screens` does everything, including the secured broker the ACL screenshots need).                                      |
| `pnpm release:pack`                                  | Build the npm tarballs into `release/` (`RELEASE_DIR` packs elsewhere; the directory is emptied first).                                                                                                   |
| `make ci`                                            | The whole CI pipeline on this machine (see [Local CI](#local-ci)). `make` lists every target.                                                                                                             |

The full gate before you push is `make ci`. Without Docker, run at least `pnpm format:check && pnpm lint && pnpm typecheck && pnpm build && pnpm test && pnpm docs:check`.

**Git hooks** (installed by `pnpm install`; `make hooks` reinstalls them): the pre-commit hook runs ESLint `--fix` and Prettier on the staged files only, then the package-boundary check. It takes seconds. `git commit --no-verify` skips it once.

## Local CI

`scripts/ci-local.sh` runs the GitHub workflows' jobs on your machine, step for step, so a change is proven before it is pushed and costs no Actions minutes. When a workflow changes, change the script with it. The `Makefile` wraps it:

| Target             | Mirrors           | What it runs                                                                                                                                                                                            |
| ------------------ | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `make ci`          | `ci.yml`          | `quality`, `docker`, `e2e` below, in that order                                                                                                                                                         |
| `make quality`     | `ci.yml` quality  | install (frozen lockfile) → boundaries → format → lint → typecheck → build → `docs:check` → unit/integration tests → `pnpm audit` (critical) → npm tarballs + `.vsix`                                   |
| `make docker`      | `ci.yml` docker   | `docker build -t kafka-nexus:ci-local .` → the image refuses to start without authentication → the compose stack becomes healthy, serves the dashboard and answers `401` to an unauthenticated API call |
| `make e2e`         | `ci.yml` e2e      | Playwright browser tests against a throwaway single-node Kafka                                                                                                                                          |
| `make integration` | `integration.yml` | `cluster` (3 brokers: RF=3, reassignment, a real broker outage), `registry` (Avro, Protobuf, JSON Schema decoding), `secure` (SASL_SSL, SCRAM, PLAIN, OAUTHBEARER, ACLs)                                |
| `make ci-all`      | both              | everything; what a release should pass                                                                                                                                                                  |
| `make screens`     | (no workflow)     | regenerates every `docs/images/*.png` (dashboard in both themes, ACLs on the secured broker, the VS Code webview); review and commit the changed images                                                 |

How it behaves:

- **Jobs run one at a time and stop at the first failure.** Each prints `PASS`/`FAIL <job> (<seconds>)`, then `ALL PASSED`. Every job runs as its own process, so any failing step fails the job. The exit code is non-zero on failure.
- **Every run is logged** to `.tools/ci-local/logs/run-<date>-<time>.log` in the main checkout (git-ignored); the path is printed at the end.
- **It leaves your setup alone.** Tarballs go to a scratch directory, not `release/`. The Docker smoke test uses its own compose project, container names, image tag (`kafka-nexus:ci-local`) and port (`CI_LOCAL_NEXUS_PORT`, default 24000), and never reads your `.env`. E2E gets its own Kafka on `CI_LOCAL_E2E_KAFKA_PORT` (default 29092). An integration stack that is already running is reused and left running; one the job starts is removed afterwards (`CI_LOCAL_KEEP_STACKS=1` keeps it). A port taken by something else is reported, not fought over.
- **One run at a time** (a lock in `$XDG_RUNTIME_DIR`), at nice 19 and idle I/O priority so the desktop stays responsive.
- **Turbo's cache is used**, like a warm runner. `CI_LOCAL_NO_CACHE=1 make ci` re-executes everything, as a fresh runner would.
- **Docker:** if no `DOCKER_HOST`/`DOCKER_CONTEXT` is set, it uses the system engine (`default` context), like the `docker/` scripts. Chromium for e2e is installed on first use. If it can't launch, install its OS libraries once: `sudo pnpm --filter @kafka-nexus/e2e exec playwright install-deps chromium`.

Measured on the development laptop (2026-10-17, `CI_LOCAL_NO_CACHE=1`): `quality` 227 s, `docker` 141 s, `e2e` 110 s (plus a one-off 190 MB Chromium download), `cluster` 50 s, `registry` 56 s, `secure` 132 s. So `make ci` takes about 8 minutes and `make integration` about 4.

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

`verify-daemon.mjs` documents every knob (`VERIFY_*`) in its header. CI runs the same scenarios in `.github/workflows/integration.yml`; `make integration` runs all three docker environments (2–4) for you, starting and stopping the stacks and daemons.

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
2. Update `CHANGELOG.md`, run `make ci-all`, merge to `main`.
3. Tag and push: `git tag v0.2.0 && git push origin v0.2.0`.

The **Release** workflow verifies the tag equals the package version, runs the checks and tests, packs both npm tarballs and the VS Code extension, builds and pushes the Docker image to GHCR, creates a GitHub Release with checksums, and (only if the `NPM_TOKEN` secret is set) publishes to npm.

## Discoverability metadata

What search engines, GitHub, npm and the VS Code Marketplace index, and where each piece lives:

| What                                                                             | Where                                                                                                                                                                                                        |
| -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Repository description and topics (GitHub search, topic pages, Google's snippet) | GitHub repository settings, not a file. Set with `gh repo edit --description "…" --add-topic kafka,apache-kafka,kafka-ui,…` (at most 20 topics).                                                             |
| Social preview (the image in link previews)                                      | [`.github/social-preview.png`](../.github/social-preview.png), 1280×640. GitHub has no API for it: upload it under _Settings → General → Social preview_.                                                    |
| npm package description, keywords, repository links                              | `scripts/pack-release.mjs` (the `package.json` written into the tarball)                                                                                                                                     |
| VS Code Marketplace listing                                                      | `apps/vscode-extension/package.json` (description, keywords, categories, gallery banner) and `apps/vscode-extension/README.md` (the listing page; its images use absolute URLs, as the Marketplace requires) |
| Opening sentence of the README                                                   | Used as the description in many search results; keep "Apache Kafka" and "web UI" in it                                                                                                                       |

Update these together when the product's scope changes.

## CI

| Workflow          | Runs                  | Covers                                                                                                                                                                                    |
| ----------------- | --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ci.yml`          | every push / PR       | boundaries, format, lint, typecheck, build, tests, dependency audit, packaging; browser e2e against a Kafka service; Docker image build + refuses-unauthenticated + healthy compose stack |
| `integration.yml` | main, nightly, manual | secured Kafka, 3-broker cluster (incl. outage), Schema Registry                                                                                                                           |
| `release.yml`     | version tags          | release artifacts, GHCR image, optional npm publish                                                                                                                                       |
| Dependabot        | weekly                | npm and Docker: minor/patch only (majors are manual, see below); GitHub Actions: all versions                                                                                             |

`make ci` and `make integration` run the first two on your machine ([Local CI](#local-ci)).

**Major upgrades are manual.** Dependabot proposes minor and patch updates for npm and Docker only: a major (TypeScript, ESLint, Tailwind, Vitest, NestJS, ...) needs code changes a bot cannot make, so its PR would never go green by itself. To take one, run `pnpm up <package>@latest`, fix what breaks, and run the full gate (`make ci`). Keep `@types/node` and the Docker base image on the Node major from `.nvmrc`. `@types/vscode` is never bumped by the bot: it must match `engines.vscode` in the extension (the oldest VS Code supported, which `vsce package` enforces), so raise both together when dropping old VS Code versions.

## Working with Claude Code

`CLAUDE.md` is the operating manual; `.claude/agents` (Kafka architect, NestJS, React UI, extension), `.claude/skills` and `.claude/tools` encode the conventions above. Ask Claude to read the relevant skill first (`kafka-semantics` before touching `packages/core`).
