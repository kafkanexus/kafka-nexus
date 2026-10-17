# Local CI: the GitHub workflows' jobs, run on this machine by scripts/ci-local.sh (one at a time, stopping at the
# first failure, logged to .tools/ci-local/logs/). `make` or `make help` lists the targets.
CI_LOCAL := scripts/ci-local.sh

.DEFAULT_GOAL := help
.PHONY: help ci quality docker e2e integration cluster registry secure ci-all screens hooks

help: ## List the targets
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-12s %s\n", $$1, $$2}'

ci: ## Everything ci.yml runs: quality, docker, e2e
	@$(CI_LOCAL) run ci

quality: ## Install, boundaries, format, lint, typecheck, build, docs, unit/integration tests, audit, packaging
	@$(CI_LOCAL) run quality

docker: ## Docker image build, fail-closed check, compose stack health + smoke test
	@$(CI_LOCAL) run docker

e2e: ## Playwright browser tests against a throwaway Kafka
	@$(CI_LOCAL) run e2e

integration: ## Everything integration.yml runs: cluster, registry, secure
	@$(CI_LOCAL) run integration

cluster: ## 3-broker KRaft cluster: RF=3, reassignment, broker outage
	@$(CI_LOCAL) run cluster

registry: ## Schema Registry decoding (Avro, Protobuf, JSON Schema)
	@$(CI_LOCAL) run registry

secure: ## SASL_SSL broker: SCRAM, PLAIN, OAUTHBEARER, ACLs
	@$(CI_LOCAL) run secure

ci-all: ## ci + integration (what a release should pass)
	@$(CI_LOCAL) run all

screens: ## Regenerate docs/images/*.png from the real UI (throwaway Kafka + secured broker)
	@$(CI_LOCAL) run screens

hooks: ## (Re)install the git hooks (pre-commit: lint-staged + boundaries)
	@pnpm exec husky
