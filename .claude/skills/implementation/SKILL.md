---
name: implementation
description: How to build, run and change Kafka Nexus safely on this machine: Node/pnpm setup, turbo tasks, package build order, dev servers, local Kafka. Use when implementing features or fixing bugs.
---

# Implementation Workflow

1. **Node 22** is required (`.nvmrc`). On machines where the default node is older: `export PATH="$HOME/.nvm/versions/node/v22.23.2/bin:$PATH"` (or `nvm use`). pnpm 9 via `packageManager`.
2. `pnpm install`. Then change code matching the surrounding style (Prettier: 110 cols, double quotes, trailing commas).
3. **Build order matters** for cross-package types: `shared-dto` and `core` are built with tsup into `dist/` (ESM+CJS+d.ts) and consumed through their `exports`. Turbo runs `^build` before `lint`, `typecheck`, `test`, so `pnpm typecheck` from the root is always safe. If you run a single package's tools by hand after editing `shared-dto`/`core`, rebuild them first: `pnpm --filter @kafka-nexus/shared-dto build`.
4. `ui-components` is **source-consumed** (no build; web-ui compiles it and Tailwind scans it).
5. **Run it**:
   - Kafka: `docker compose -f docker-compose.dev.yml up -d`
   - everything: `pnpm dev` (turbo: daemon via tsx watch, web-ui via Vite on :5173 proxying `/api` and `/socket.io` to :4000; extension via tsup --watch)
   - one app: `pnpm --filter @kafka-nexus/daemon-server dev`
6. **Verify** with the `testing` skill; fix root causes, never silence lint/tests.

## Gotchas

- Daemon tests run under esbuild without decorator metadata: keep explicit `@Inject(...)` on every Nest constructor parameter.
- `FakeKafkaCluster` lives in `@kafka-nexus/core/testing` (a separate tsup entry). If you add fake behaviour, rebuild core before the daemon tests see it.
- Vite dev proxies to `NEXUS_DAEMON_URL` (default `http://127.0.0.1:4000`).
- zsh: an unmatched glob aborts the whole command (it has silently skipped cleanups); use `find … -delete`.
- `pnpm install` can hang on an interactive prompt: use `CI=true pnpm install` (add `--no-frozen-lockfile` after changing dependencies).
- Docker: if the CLI's active context is a stopped Docker Desktop, use `DOCKER_CONTEXT=default` per command (don't change the user's global context). Image pulls can time out: retry.
- Scripted multi-line text replacements silently no-op after Prettier reflows a file: use a helper that fails when the pattern is missing, and re-read the file.
- `.gitignore` hides files from git **and from Prettier 3**, and an unanchored entry matches at any depth: `release` once swallowed `scripts/release/kafka-nexus.mjs`, so everything passed locally and CI failed on a clean checkout. Anchor root-only entries (`/release`), check new files with `git check-ignore -v <path>`, and before pushing run the CI steps on a pristine export of the index: `git checkout-index -a --prefix="$(mktemp -d)/"`, then `pnpm install --frozen-lockfile` and the gate there.
- Real-Kafka work: `docker/` has plain, secure (`gen-certs.sh`, `setup.sh`), 3-broker and Schema Registry stacks (ports 9092, 9093/9094, 19092-19094, 8081). Stop one stack before starting another that shares a port.
- The daemon loads `.env` from the repo root or its own directory (real env vars win). Never print or commit `.env`.
