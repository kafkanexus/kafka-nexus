# Deployment

Kafka Nexus is one process: a Node.js daemon that serves the dashboard, the REST API, the Socket.IO stream and `/metrics` on a single port. Deploy it however you deploy small services; three tested options follow.

|                                  | Docker          | npm (systemd) | Offline |
| -------------------------------- | --------------- | ------------- | ------- |
| Needs Docker                     | yes             | no            | no      |
| Needs Node.js 22                 | no              | yes           | yes     |
| Needs an npm registry at install | no (built once) | yes           | **no**  |

## Before you expose it

Read [Security](security.md). In short: authentication on, TLS in front, a least-privilege Kafka principal.

## Docker

The image (`Dockerfile`) is multi-stage: it builds everything, packs the same tarball the npm install uses, and installs it into a slim Node 22 runtime. It runs as the unprivileged `node` user, has a health check, and **refuses to start without authentication** because it must listen on `0.0.0.0`.

```bash
docker build -t kafka-nexus .
docker run -d --name kafka-nexus -p 127.0.0.1:4000:4000 \
  -e NEXUS_API_TOKEN="$(openssl rand -hex 24)" \
  -e KAFKA_BROKERS=broker1:9092,broker2:9092 \
  --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges:true \
  kafka-nexus
```

`docker-compose.yml` in the repository does the same with a demo Kafka and hardening flags (read-only root filesystem, all capabilities dropped). For secured Kafka, mount your CA and pass the `KAFKA_*` settings from [Configuration](configuration.md):

```yaml
environment:
  KAFKA_BROKERS: broker1:9093
  KAFKA_SECURITY_PROTOCOL: SASL_SSL
  KAFKA_SASL_MECHANISM: scram-sha-512
  KAFKA_SASL_USERNAME: ${KAFKA_SASL_USERNAME}
  KAFKA_SASL_PASSWORD: ${KAFKA_SASL_PASSWORD}
  KAFKA_SSL_CA_FILE: /certs/ca.pem
volumes:
  - ./certs:/certs:ro
```

**Networking gotcha:** the daemon (in the container) must be able to reach the _advertised_ broker addresses, not just the bootstrap address. If Kafka runs on your host, use `host.docker.internal` (or put both on one Docker network and use the service name) and make sure the broker's `advertised.listeners` matches. See [Troubleshooting](troubleshooting.md#the-cluster-is-unavailable-but-the-bootstrap-address-is-correct).

Tagged releases also publish an image to GitHub's container registry (`ghcr.io/<owner>/<repo>`), see [Releasing](development.md#releasing).

## npm tarball + systemd (no Docker)

Requires **Node.js 22+** on the server.

```bash
# on a build machine (or download the artifact from a GitHub release)
pnpm install && pnpm release:pack     # → release/kafka-nexus-<version>.tgz  and  …-offline.tgz

# on the server
sudo useradd -r -s /usr/sbin/nologin kafka-nexus
sudo mkdir -p /opt/kafka-nexus && sudo chown kafka-nexus /opt/kafka-nexus
scp release/kafka-nexus-0.1.1.tgz server:/tmp/
sudo -u kafka-nexus npm install --prefix /opt/kafka-nexus /tmp/kafka-nexus-0.1.1.tgz
```

**No registry on the server?** Use the offline tarball, which bundles every production dependency:

```bash
sudo -u kafka-nexus npm install --offline --prefix /opt/kafka-nexus /tmp/kafka-nexus-0.1.1-offline.tgz
```

Configuration lives in an environment file readable only by the service user:

```bash
sudo install -m 600 -o kafka-nexus /dev/null /etc/kafka-nexus.env
sudoedit /etc/kafka-nexus.env
```

```bash
NEXUS_HOST=127.0.0.1                     # the reverse proxy is the public face
NEXUS_PORT=4000
NEXUS_USERS_FILE=/etc/kafka-nexus/users.json      # or NEXUS_API_TOKEN=$(openssl rand -hex 24)
NEXUS_AUDIT_LOG_FILE=/var/log/kafka-nexus/audit.jsonl
KAFKA_BROKERS=broker1:9093,broker2:9093
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=scram-sha-512
KAFKA_SASL_USERNAME=svc-nexus
KAFKA_SASL_PASSWORD=…
KAFKA_SSL_CA_FILE=/etc/ssl/kafka-ca.pem
```

Try it once by hand:

```bash
sudo -u kafka-nexus /opt/kafka-nexus/node_modules/.bin/kafka-nexus start --env-file /etc/kafka-nexus.env
curl localhost:4000/api/health      # {"data":{"status":"ok",…}}
```

Then run it as a service, `/etc/systemd/system/kafka-nexus.service`:

```ini
[Unit]
Description=Kafka Nexus
After=network-online.target
Wants=network-online.target

[Service]
User=kafka-nexus
ExecStart=/usr/bin/node /opt/kafka-nexus/node_modules/kafka-nexus/bin/kafka-nexus.mjs start --env-file /etc/kafka-nexus.env
Restart=on-failure
RestartSec=3
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=/var/log/kafka-nexus

[Install]
WantedBy=multi-user.target
```

```bash
sudo mkdir -p /var/log/kafka-nexus && sudo chown kafka-nexus /var/log/kafka-nexus
sudo systemctl daemon-reload && sudo systemctl enable --now kafka-nexus
journalctl -u kafka-nexus -f
```

### Upgrading

Install the new tarball over the old one and restart: `sudo -u kafka-nexus npm install --prefix /opt/kafka-nexus ./kafka-nexus-<new>.tgz && sudo systemctl restart kafka-nexus`. There is no database or on-disk state to migrate; in-memory history restarts empty.

## Behind a TLS reverse proxy

The bearer token travels in a header, so **always** terminate TLS in front of the daemon when it is reachable from other machines. The proxy must forward **WebSockets** (`/socket.io`) and shouldn't buffer or time out long-lived connections.

### Caddy

```
kafka-nexus.example.com {
    reverse_proxy 127.0.0.1:4000
}
```

Caddy obtains certificates automatically and proxies WebSockets out of the box.

### nginx

```nginx
server {
    listen 443 ssl http2;
    server_name kafka-nexus.example.com;
    ssl_certificate     /etc/ssl/kafka-nexus.crt;
    ssl_certificate_key /etc/ssl/kafka-nexus.key;

    location / {
        proxy_pass http://127.0.0.1:4000;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;       # WebSockets
        proxy_set_header Connection "upgrade";
        proxy_set_header Host $host;
        proxy_read_timeout 1h;                        # keep live tails open
        proxy_buffering off;
    }
}
```

## Sizing and limits

The daemon is light: it holds a few Kafka connections per cluster plus one consumer per open message tail. The defaults (`NEXUS_MAX_STREAMS_PER_CLIENT=8`, `NEXUS_MAX_STREAMS_TOTAL=64`) bound the load a crowd of viewers can put on your brokers. History is in memory and bounded (see [Configuration](configuration.md#history-and-monitoring)). A single instance comfortably serves a team; there is no shared state, so run one instance per environment rather than clustering it.
