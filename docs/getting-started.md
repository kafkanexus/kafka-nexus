# Getting started

Five minutes from zero to a working dashboard. Pick the path that fits.

| I want to…                               | Use                                                |
| ---------------------------------------- | -------------------------------------------------- |
| Try it now with a throwaway Kafka        | [Docker Compose](#option-1-docker-compose-fastest) |
| Point it at my existing Kafka, no Docker | [npm tarball](#option-2-install-the-npm-tarball)   |
| Hack on the code                         | [From source](#option-3-from-source)               |
| Deploy on a server                       | [Deployment guide](deployment.md)                  |

## Option 1: Docker Compose (fastest)

Requires Docker with the Compose plugin.

```bash
git clone <your repository URL> kafka-nexus && cd kafka-nexus
echo "NEXUS_API_TOKEN=$(openssl rand -hex 24)" > .env
docker compose up -d --build
```

Open <http://localhost:4000> and enter the token from `.env` when asked. The stack contains a single-node Kafka (also reachable from your machine at `localhost:9092`) and Kafka Nexus.

To use your **own** cluster instead, delete the `kafka` service from `docker-compose.yml` and set `KAFKA_BROKERS` (and the security variables from [Configuration](configuration.md)) in `.env`.

> **Why a token?** Inside a container the daemon must listen on all interfaces, and it refuses to do that without authentication. See [Security](security.md).

## Option 2: Install the npm tarball

Requires **Node.js 22 or newer**.

```bash
# The small tarball needs an npm registry (or mirror) to fetch dependencies:
npm install --prefix ~/kafka-nexus ./kafka-nexus-0.1.0.tgz
# The offline tarball has every dependency inside (no registry needed):
npm install --offline --prefix ~/kafka-nexus ./kafka-nexus-0.1.0-offline.tgz

export KAFKA_BROKERS=broker1:9092,broker2:9092
~/kafka-nexus/node_modules/.bin/kafka-nexus start
```

Open <http://127.0.0.1:4000>. By default it listens on loopback only and needs no token. To share it, see [Deployment](deployment.md).

## Option 3: From source

Requires Node.js 22 and pnpm 9 (`corepack enable`).

```bash
pnpm install
docker compose -f docker-compose.dev.yml up -d   # a local Kafka on localhost:9092
pnpm dev                                          # daemon :4000 + dashboard :5173
```

Open <http://localhost:5173> (the dev server proxies `/api` and `/socket.io` to the daemon).

## Your first five minutes

1. **Overview** shows the cluster's state, brokers and which one is the controller.
2. **Topics → pick one → Messages → Start tailing** streams live records. Click a row to see the full value, key and headers.
3. **Produce** sends a test message; watch it arrive in the tail.
4. **Consumer groups** shows lag per partition and a trend over the last hour.
5. **Configuration** lets you change retention safely, with a dry-run and a confirmation for anything that can delete data.

Continue with the [feature tour](features.md).

## Something wrong?

See [Troubleshooting](troubleshooting.md). The most common first-run problems are Kafka's _advertised listeners_ (the daemon can reach the bootstrap address but not the address the broker advertises) and TLS certificates the daemon doesn't trust.
