#!/usr/bin/env bash
# Runs the CI workflows' jobs on this machine, one at a time, so a change is validated before it is pushed and no
# GitHub Actions minutes are spent. It mirrors .github/workflows/ci.yml and integration.yml step for step; when a
# workflow changes, change this file with it. `make ci` is the short form (see the Makefile).
#
#   scripts/ci-local.sh run [job|group...]   run jobs in this checkout, in order, stopping at the first failure
#   scripts/ci-local.sh list                 list the jobs and groups
#
# Groups: `ci` = quality docker e2e (ci.yml, the default), `integration` = cluster registry secure (integration.yml),
# `all` = both. `screens` (in no group) regenerates docs/images/*.png. Every run is logged to .tools/ci-local/logs/ in the main checkout and ends with PASS/FAIL per job.
#
# It never touches a development setup: release tarballs are packed into a scratch directory (not release/), the
# Docker smoke test uses its own compose project, container names, image tag and port, e2e gets its own Kafka on
# CI_LOCAL_E2E_KAFKA_PORT, the shell's .env is not read, and a test stack is torn down only if this run started it.
#
# Knobs: CI_LOCAL_NO_CACHE=1 (turbo --force, as on a fresh runner), CI_LOCAL_NICE (19), CI_LOCAL_LOCK,
# CI_LOCAL_NEXUS_PORT (24000), CI_LOCAL_E2E_KAFKA_PORT (29092), CI_LOCAL_KEEP_STACKS=1 (leave stacks running).
set -euo pipefail

SELF="$(readlink -f "${BASH_SOURCE[0]}")"
REPO="$(cd "$(dirname "$SELF")/.." && pwd)"
COMMON_DIR="$(git -C "$REPO" rev-parse --path-format=absolute --git-common-dir)"
MAIN_CHECKOUT="$(dirname "$COMMON_DIR")"
STATE="${CI_LOCAL_STATE:-$MAIN_CHECKOUT/.tools/ci-local}"
LOCK="${CI_LOCAL_LOCK:-${XDG_RUNTIME_DIR:-/tmp}/kafka-nexus-ci-local.lock}"
IMAGE=kafka-nexus:ci-local
KAFKA_IMAGE=apache/kafka:3.9.0

# As on a GitHub runner: CI is set, telemetry and the husky install are off.
export CI=true TURBO_TELEMETRY_DISABLED=1 HUSKY=0 KAFKAJS_NO_PARTITIONER_WARNING=1
[[ -z ${CI_LOCAL_NO_CACHE:-} ]] || export TURBO_FORCE=true
export PATH="$HOME/.nvm/versions/node/v$(tr -d '[:space:]v' <"$REPO/.nvmrc")/bin:$PATH"
# The selected CLI context may be Docker Desktop, which is often not running on Linux; the repo's docker/ scripts use
# the system engine ("default") when /var/run/docker.sock is present. On macOS (Docker Desktop) leave the active
# context alone. An explicit DOCKER_HOST or DOCKER_CONTEXT still wins.
if [[ -z ${DOCKER_HOST:-}${DOCKER_CONTEXT:-} ]] && [[ -S /var/run/docker.sock ]]; then
  export DOCKER_CONTEXT=default
fi

step() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }

# Cleanup actions registered by a job (shell code, each with its own redirections), run in reverse order when the
# job's process exits, also on failure. CI_LOCAL_STATUS holds the job's exit status by then.
CLEANUP=()
defer() { CLEANUP+=("$1"); }

run_cleanup() {
  local i
  for ((i = ${#CLEANUP[@]} - 1; i >= 0; i--)); do eval "${CLEANUP[i]}" || true; done
}

port_busy() { (echo >"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

# stack_up <compose file> <host port...>: start a docker/ test stack. A stack that is already running (a developer's)
# is reused and left running; one this job starts is removed when the job ends. A busy port that the stack does not
# own is reported instead of colliding with it.
stack_up() {
  local file=$1 port
  shift
  if [[ -n "$(docker compose -f "$file" ps -q --status running)" ]]; then
    echo "reusing the running stack from $file"
    return
  fi
  for port in "$@"; do
    if port_busy "$port"; then
      echo "port $port is in use (a development Kafka?); stop it or skip this job" >&2
      return 1
    fi
  done
  [[ -n ${CI_LOCAL_KEEP_STACKS:-} ]] || defer "docker compose -f '$file' down -v --remove-orphans >/dev/null 2>&1"
  docker compose -f "$file" up -d
}

# start_daemon <port> [VAR=value...]: the built daemon in the background, as integration.yml starts it, then wait
# for /api/health (CI sleeps 8 s instead). It is stopped when the job ends.
start_daemon() {
  local port=$1 pid
  shift
  port_busy "$port" && { echo "port $port is already in use" >&2; return 1; }
  (cd "$REPO/apps/daemon-server" && exec env "$@" NEXUS_PORT="$port" NEXUS_METRICS_INTERVAL_MS=0 node dist/main.js) \
    >"$SCRATCH/daemon-$port.log" 2>&1 &
  pid=$!
  defer "kill $pid 2>/dev/null"
  for _ in $(seq 1 60); do
    curl -sf "http://127.0.0.1:$port/api/health" >/dev/null && return 0
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.5
  done
  echo "the daemon on :$port did not start" >&2
  tail -50 "$SCRATCH/daemon-$port.log" >&2
  return 1
}

# ---- ci.yml ------------------------------------------------------------------------------------------------------

job_quality() {
  step "quality: install → boundaries → format → lint → typecheck → build → docs → test → audit → package"
  cd "$REPO"
  pnpm install --frozen-lockfile
  node .claude/tools/check-boundaries.mjs
  pnpm format:check
  pnpm lint
  pnpm typecheck
  pnpm build
  pnpm docs:check
  pnpm test
  pnpm audit --prod --audit-level critical
  # CI uploads these as artifacts; here they only prove packaging works, so they go to scratch, not release/.
  RELEASE_DIR="$SCRATCH/release" node scripts/pack-release.mjs
  pnpm --filter kafka-nexus-vscode run package --out "$SCRATCH/release/"
}

job_docker() {
  step "docker: image builds, refuses to start unauthenticated, compose stack becomes healthy and serves"
  cd "$REPO"
  docker build -t "$IMAGE" .

  local out
  out="$(docker run --rm "$IMAGE" start 2>&1 || true)"
  if grep -q "no authentication is configured" <<<"$out"; then echo ok; else echo "expected a fail-closed refusal"; return 1; fi

  # docker-compose.yml with its own project, names, image and loopback port, so a running demo stack is untouched.
  local project=kafka-nexus-ci container=kafka-nexus-ci port="${CI_LOCAL_NEXUS_PORT:-24000}"
  local overlay="$SCRATCH/compose.ci.yml" envfile="$SCRATCH/ci.env"
  cat >"$overlay" <<EOF
services:
  nexus:
    image: $IMAGE
    container_name: $container
    ports: !override
      - "127.0.0.1:$port:4000"
  kafka:
    container_name: $container-kafka
    ports: !reset []
EOF
  echo "NEXUS_API_TOKEN=ci-token-0123456789abcdef0123" >"$envfile"
  local compose=(docker compose -p "$project" --env-file "$envfile" -f docker-compose.yml -f "$overlay")
  "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true # left over from an interrupted run
  port_busy "$port" && { echo "port $port is in use; set CI_LOCAL_NEXUS_PORT" >&2; return 1; }
  defer "$(printf '%q ' "${compose[@]}") down -v --remove-orphans >/dev/null 2>&1"
  defer "[[ \$CI_LOCAL_STATUS == 0 ]] || $(printf '%q ' "${compose[@]}") logs --no-color | tail -100 >&2"
  "${compose[@]}" up -d --no-build

  for _ in $(seq 1 60); do
    [[ "$(docker inspect -f '{{.State.Health.Status}}' "$container")" == healthy ]] && break
    sleep 3
  done
  docker inspect -f '{{.State.Health.Status}}' "$container" | grep -q healthy

  local health page
  health="$(curl -sf "localhost:$port/api/health")"
  grep -q '"status":"ok"' <<<"$health"
  page="$(curl -sf -H 'accept: text/html' "localhost:$port/")"
  grep -q "Kafka Nexus" <<<"$page"
  test "$(curl -s -o /dev/null -w '%{http_code}' "localhost:$port/api/topics")" = 401
  echo "image $IMAGE: healthy, serves the dashboard, and refuses unauthenticated API calls"
}

job_e2e() {
  step "e2e: Playwright browser tests against a real single-node Kafka"
  cd "$REPO"
  pnpm install --frozen-lockfile
  pnpm build
  # CI adds --with-deps (apt, needs root). If Chromium fails to launch, install them once:
  #   sudo pnpm --filter @kafka-nexus/e2e exec playwright install-deps chromium
  pnpm --filter @kafka-nexus/e2e exec playwright install chromium
  throwaway_kafka
  KAFKA_BROKERS="localhost:$E2E_KAFKA_PORT" pnpm e2e
}

# throwaway_kafka: the same single-node broker as ci.yml's service container, removed when the job ends. It gets its
# own port (CI_LOCAL_E2E_KAFKA_PORT), so a development Kafka on 9092 is untouched, and listens on that same port inside
# the container: the address it advertises then works both from the host and for the readiness probe run inside it.
throwaway_kafka() {
  local name=kafka-nexus-ci-e2e-kafka
  E2E_KAFKA_PORT="${CI_LOCAL_E2E_KAFKA_PORT:-29092}"
  docker rm -f "$name" >/dev/null 2>&1 || true
  port_busy "$E2E_KAFKA_PORT" && { echo "port $E2E_KAFKA_PORT is in use; set CI_LOCAL_E2E_KAFKA_PORT" >&2; return 1; }
  defer "docker rm -f $name >/dev/null 2>&1"
  docker run -d --name "$name" -p "127.0.0.1:$E2E_KAFKA_PORT:$E2E_KAFKA_PORT" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS="PLAINTEXT://:$E2E_KAFKA_PORT,CONTROLLER://:9093" \
    -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://localhost:$E2E_KAFKA_PORT" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    "$KAFKA_IMAGE" >/dev/null
  # A bound port is not a ready broker (docker-proxy accepts first), so ask Kafka itself.
  for _ in $(seq 1 60); do
    timeout 20 docker exec "$name" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "localhost:$E2E_KAFKA_PORT" \
      --list >/dev/null 2>&1 && return 0
    sleep 2
  done
  echo "the throwaway Kafka did not become ready" >&2
  docker logs --tail 50 "$name" >&2
  return 1
}

# ---- integration.yml -----------------------------------------------------------------------------------------------

job_cluster() {
  step "cluster: 3-broker KRaft cluster (RF=3, reassignment, broker outage)"
  cd "$REPO"
  pnpm install --frozen-lockfile && pnpm build
  stack_up docker/cluster/compose.yml 19092 19093 19094
  for _ in $(seq 1 60); do
    docker exec kafka-nexus-cluster-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --list \
      >/dev/null 2>&1 && break
    sleep 3
  done
  local brokers=localhost:19092,localhost:19093,localhost:19094 token=ci-cluster-token-0123456789
  start_daemon 4400 KAFKA_BROKERS="$brokers" NEXUS_API_TOKEN="$token"
  # The outage check stops broker 3 and starts it again.
  NEXUS_URL=http://127.0.0.1:4400 NEXUS_API_TOKEN="$token" KAFKA_BROKERS="$brokers" VERIFY_RF=3 \
    VERIFY_STOP_CONTAINER=kafka-nexus-cluster-3 node .claude/tools/verify-daemon.mjs
}

job_registry() {
  step "registry: Schema Registry (Avro, Protobuf, JSON Schema decoding)"
  cd "$REPO"
  pnpm install --frozen-lockfile && pnpm build
  stack_up docker/registry/compose.yml 9092 8081
  for _ in $(seq 1 60); do curl -sf localhost:8081/subjects >/dev/null && break; sleep 3; done
  local token=ci-registry-token-0123456789
  start_daemon 4600 KAFKA_BROKERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 NEXUS_API_TOKEN="$token"
  NEXUS_URL=http://127.0.0.1:4600 NEXUS_API_TOKEN="$token" KAFKA_BROKERS=localhost:9092 \
    VERIFY_REGISTRY=http://localhost:8081 node .claude/tools/verify-daemon.mjs
}

job_secure() {
  step "secure: SASL_SSL broker (SCRAM, PLAIN, OAUTHBEARER) with ACLs"
  cd "$REPO"
  pnpm install --frozen-lockfile && pnpm build
  ./docker/secure/gen-certs.sh
  stack_up docker/secure/compose.yml 9093 9094
  ./docker/secure/setup.sh
  node .claude/tools/verify-secure.mjs
}

# ---- documentation screenshots (not part of a workflow) -------------------------------------------------------------

job_screens() {
  step "screens: regenerate docs/images/*.png from the real UI (both themes, ACLs, VS Code webview)"
  cd "$REPO"
  pnpm install --frozen-lockfile
  pnpm build
  pnpm --filter @kafka-nexus/e2e exec playwright install chromium
  throwaway_kafka
  # The ACL page needs a cluster with an authorizer: the secured stack.
  ./docker/secure/gen-certs.sh
  stack_up docker/secure/compose.yml 9093 9094
  ./docker/secure/setup.sh
  KAFKA_BROKERS="localhost:$E2E_KAFKA_PORT" SCREENSHOTS=1 SECURE_KAFKA=1 \
    pnpm --filter @kafka-nexus/e2e exec playwright test tests/screenshots.spec.ts tests/vscode-webview.spec.ts
  git -C "$REPO" status --short -- docs/images
}

# ---- runner --------------------------------------------------------------------------------------------------------

CI_JOBS=(quality docker e2e)
INTEGRATION_JOBS=(cluster registry secure)

expand() { # expand <job|group...>: print the jobs, one per line
  local arg
  for arg in "$@"; do
    case $arg in
      ci) printf '%s\n' "${CI_JOBS[@]}" ;;
      integration) printf '%s\n' "${INTEGRATION_JOBS[@]}" ;;
      all) printf '%s\n' "${CI_JOBS[@]}" "${INTEGRATION_JOBS[@]}" ;;
      *)
        declare -F "job_$arg" >/dev/null || { echo "unknown job: $arg (see: $0 list)" >&2; return 2; }
        echo "$arg"
        ;;
    esac
  done
}

cmd_run() {
  local jobs=() job started failed="" listed line
  listed="$(expand "${@:-ci}")" || return 2
  while IFS= read -r line; do
    [[ -n $line ]] && jobs+=("$line")
  done <<<"$listed"
  # Lowest CPU and I/O priority, inherited by every build and test process, so the desktop stays responsive.
  # Containers are started by dockerd and do not inherit it.
  renice -n "${CI_LOCAL_NICE:-19}" -p $$ >/dev/null
  ionice -c 3 -p $$ 2>/dev/null || true
  mkdir -p "$STATE/logs"
  local log
  log="$STATE/logs/run-$(date +%Y%m%d-%H%M%S).log"
  exec 3>&1 4>&2 > >(tee "$log") 2>&1
  local tee_pid="${!:-}"
  if command -v flock >/dev/null 2>&1; then
    exec 9>"$LOCK"
    flock -n 9 || { echo "waiting for another local CI run to finish"; flock 9; }
  fi
  echo "local CI on $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted changes): ${jobs[*]}"
  for job in "${jobs[@]}"; do
    started=$SECONDS
    # A separate process: bash ignores set -e inside a function called as an `if` condition, so a failing step would
    # not end the job.
    if "$SELF" job "$job"; then
      echo "PASS $job ($((SECONDS - started))s)"
    else
      echo "FAIL $job ($((SECONDS - started))s)"
      failed=$job
      break
    fi
  done
  [[ -n $failed ]] || echo "ALL PASSED: ${jobs[*]}"
  echo "log: $log"
  exec 1>&3 2>&4 3>&- 4>&-
  [[ -n $tee_pid ]] && wait "$tee_pid" 2>/dev/null || true
  [[ -z $failed ]]
}

cmd_job() {
  local name=$1
  SCRATCH="$(mktemp -d "${TMPDIR:-/tmp}/kafka-nexus-ci-$name.XXXXXX")"
  defer "rm -rf '$SCRATCH'"
  trap 'CI_LOCAL_STATUS=$?; run_cleanup; exit $CI_LOCAL_STATUS' EXIT
  # Interrupted (Ctrl-C, kill): still remove the job's containers and daemons on the way out.
  trap 'exit 130' INT TERM
  "job_$name"
}

case ${1:-} in
  run) shift; cmd_run "$@" ;;
  job) cmd_job "$2" ;;
  list)
    echo "groups: ci = ${CI_JOBS[*]} (default) | integration = ${INTEGRATION_JOBS[*]} | all"
    echo "jobs:   ${CI_JOBS[*]} ${INTEGRATION_JOBS[*]} screens (docs/images; in no group)"
    ;;
  *)
    sed -n '2,18p' "$SELF" | sed 's/^# \{0,1\}//'
    [[ ${1:-} == -h || ${1:-} == --help || ${1:-} == help ]] || exit 2
    ;;
esac
