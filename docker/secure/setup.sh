#!/usr/bin/env bash
# Creates the SCRAM credentials on the secured test broker (KRaft stores them in cluster metadata).
set -euo pipefail
C=kafka-nexus-secure-kafka
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-default}"
for i in $(seq 1 60); do
  docker exec "$C" /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-secure:9092 --list >/dev/null 2>&1 && break
  sleep 2
done
# One command per mechanism: a user credential cannot be altered twice in a single request.
add() {
  for mech in SCRAM-SHA-256 SCRAM-SHA-512; do
    docker exec "$C" /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka-secure:9092 --alter \
      --add-config "$mech=[password=$2]" --entity-type users --entity-name "$1" >/dev/null
  done
}
add admin admin-secret
add alice alice-secret
echo "SCRAM users ready: admin (super user), alice (no ACLs)"
