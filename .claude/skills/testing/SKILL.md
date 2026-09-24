---
name: testing
description: Choose and run the verification a Kafka Nexus change needs (lint, typecheck, unit tests, real-broker validation) and report results honestly. Use before declaring any change done.
---

# Testing

Full gate: `pnpm lint && pnpm typecheck && pnpm test && pnpm build` (+ `pnpm format:check`, `node .claude/tools/check-boundaries.mjs`).

| Change touches                          | Minimum verification                                                                                                           |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `packages/shared-dto`                   | its tests **and** everything downstream (contracts ripple): `pnpm test`                                                        |
| `packages/core`                         | core tests (`FakeKafkaCluster`) + daemon tests; if broker semantics are involved, `verify-daemon.mjs` against a real broker    |
| `apps/daemon-server`                    | its REST + WebSocket tests (they assert resource cleanup)                                                                      |
| `packages/ui-components`, `apps/web-ui` | component/page tests: loading, empty, error, data states; keyboard paths                                                       |
| `apps/vscode-extension`                 | bridge/protocol tests; `pnpm build` then `pnpm --filter kafka-nexus-vscode package`; `pnpm e2e` (the real webview in Chromium) |
| Docs, routes, env vars, error codes     | `pnpm docs:check` and the daemon `docs.test.ts` (fails on undocumented routes/vars/codes/events and on broken links)           |
| Packaging, Dockerfile                   | `pnpm release:pack`; install the tarballs (incl. `--offline` with an empty cache); `docker build` and run the image            |
| Anything security-relevant              | the `security` skill checklist                                                                                                 |

## Two kinds of validation. Never conflate them

- **LOCAL VALIDATION**: unit/integration tests against the in-memory fake broker. Deterministic, run in CI.
- **EXTERNAL INFRASTRUCTURE VALIDATION**: `verify-daemon.mjs` (plain; `VERIFY_RF=3` + `VERIFY_STOP_CONTAINER` on `docker/cluster`; `VERIFY_REGISTRY` on `docker/registry`), `verify-secure.mjs` (on `docker/secure`) and `pnpm e2e` against real Kafka. If no broker was available, say so; do not report integration as passed.

## Rules

- Report exactly what ran, with counts. Anything that didn't run is **NOT VERIFIED**.
- A failing test is a finding; fix the cause. Don't loosen assertions.
- New behaviour ships with tests in the same change. Streaming code must assert cleanup (no consumer left behind).
