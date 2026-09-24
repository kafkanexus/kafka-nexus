#!/usr/bin/env bash
# Generates a throwaway CA and a broker certificate (SAN: localhost, 127.0.0.1, kafka-secure) for the
# secured test cluster. Output: docker/secure/certs/{ca.pem,server.p12}. DEV/TEST ONLY: keys are not secret.
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p certs && cd certs
if [ -f server.p12 ] && [ -f ca.pem ]; then echo "certs already exist"; exit 0; fi
PASS=changeit-dev
openssl genrsa -out ca-key.pem 2048 2>/dev/null
openssl req -x509 -new -key ca-key.pem -sha256 -days 30 -subj "/CN=kafka-nexus-test-ca" -out ca.pem
openssl genrsa -out server-key.pem 2048 2>/dev/null
openssl req -new -key server-key.pem -subj "/CN=localhost" -out server.csr
cat > san.ext <<EXT
subjectAltName=DNS:localhost,DNS:kafka-secure,IP:127.0.0.1
extendedKeyUsage=serverAuth
EXT
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 30 -sha256 -extfile san.ext -out server.pem 2>/dev/null
openssl pkcs12 -export -in server.pem -inkey server-key.pem -certfile ca.pem -name kafka -passout "pass:$PASS" -out server.p12
chmod 644 ca.pem server.p12   # readable by the container user; test material only
echo "generated $(pwd)/ca.pem and server.p12 (password: $PASS)"
