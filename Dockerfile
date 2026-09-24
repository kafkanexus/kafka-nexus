# syntax=docker/dockerfile:1.7
#
# Kafka Nexus: one container running the daemon and the dashboard.
#   docker build -t kafka-nexus .
#   docker run --rm -p 4000:4000 -e NEXUS_API_TOKEN=... -e KAFKA_BROKERS=host.docker.internal:9092 kafka-nexus
#
# It installs the exact same tarball that `pnpm release:pack` produces for non-Docker installs.

# ---- build: compile everything and pack the release tarball --------------------------------------
FROM node:22-bookworm-slim AS build
WORKDIR /repo
ENV CI=true HUSKY=0
RUN corepack enable && corepack prepare pnpm@9.15.0 --activate
# Download dependencies from the lockfile alone, so source-only changes reuse this (slow) layer.
COPY pnpm-lock.yaml .npmrc ./
RUN pnpm fetch
COPY . .
RUN pnpm install --frozen-lockfile --offline && node scripts/pack-release.mjs

# ---- runtime: only Node, the tarball and its production dependencies -------------------------------
FROM node:22-bookworm-slim AS runtime
LABEL org.opencontainers.image.title="Kafka Nexus" \
      org.opencontainers.image.description="Kafka management and observability dashboard + daemon"
COPY --from=build /repo/release/kafka-nexus-*.tgz /tmp/kafka-nexus.tgz
RUN npm install -g --omit=dev --no-audit --no-fund /tmp/kafka-nexus.tgz && rm -rf /tmp/kafka-nexus.tgz /root/.npm

# Containers must listen on all interfaces; the daemon then REQUIRES authentication (NEXUS_API_TOKEN or
# NEXUS_USERS_FILE) and refuses to start without it, unless NEXUS_ALLOW_UNAUTHENTICATED=true is set.
ENV NODE_ENV=production \
    NEXUS_HOST=0.0.0.0 \
    NEXUS_PORT=4000
USER node
EXPOSE 4000
HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.NEXUS_PORT||4000)+'/api/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"
ENTRYPOINT ["kafka-nexus"]
CMD ["start"]
