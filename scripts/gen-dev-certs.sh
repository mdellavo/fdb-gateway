#!/usr/bin/env bash
set -euo pipefail

CERTS_DIR="$(cd "$(dirname "$0")/.." && pwd)/certs"
mkdir -p "$CERTS_DIR"

echo "Generating dev TLS certs in $CERTS_DIR"

# CA key + self-signed certificate (10 year validity — dev only)
openssl genrsa -out "$CERTS_DIR/ca.key" 4096
openssl req -new -x509 \
  -key "$CERTS_DIR/ca.key" \
  -out "$CERTS_DIR/ca.crt" \
  -days 3650 \
  -subj "/CN=fdb-gateway-dev-ca"

# Server key + CSR
openssl genrsa -out "$CERTS_DIR/server.key" 4096
openssl req -new \
  -key "$CERTS_DIR/server.key" \
  -out "$CERTS_DIR/server.csr" \
  -subj "/CN=localhost"

# Sign server cert with CA — SAN required by rustls
openssl x509 -req \
  -in "$CERTS_DIR/server.csr" \
  -CA "$CERTS_DIR/ca.crt" \
  -CAkey "$CERTS_DIR/ca.key" \
  -CAcreateserial \
  -out "$CERTS_DIR/server.crt" \
  -days 365 \
  -extfile <(printf "subjectAltName=DNS:localhost,IP:127.0.0.1")

rm "$CERTS_DIR/server.csr"

# Client key + CSR (for mTLS)
openssl genrsa -out "$CERTS_DIR/client.key" 4096
openssl req -new \
  -key "$CERTS_DIR/client.key" \
  -out "$CERTS_DIR/client.csr" \
  -subj "/CN=fdb-gateway-dev-client"

# Sign client cert with the same CA
openssl x509 -req \
  -in "$CERTS_DIR/client.csr" \
  -CA "$CERTS_DIR/ca.crt" \
  -CAkey "$CERTS_DIR/ca.key" \
  -CAcreateserial \
  -out "$CERTS_DIR/client.crt" \
  -days 365

rm "$CERTS_DIR/client.csr"

echo ""
echo "Done:"
echo "  certs/ca.crt     — CA cert (trusted by both server and client)"
echo "  certs/server.crt — Server cert"
echo "  certs/server.key — Server key (keep secret)"
echo "  certs/client.crt — Client cert (present for mTLS)"
echo "  certs/client.key — Client key (keep secret)"
echo ""
echo "Start gateway with one-way TLS:"
echo "  TLS_CERT_FILE=certs/server.crt TLS_KEY_FILE=certs/server.key cargo run"
echo ""
echo "Start gateway with mTLS (clients must present a cert):"
echo "  TLS_CERT_FILE=certs/server.crt TLS_KEY_FILE=certs/server.key \\"
echo "  TLS_CLIENT_CA_FILE=certs/ca.crt cargo run"
echo ""
echo "Connect CLI with mTLS:"
echo "  fdb-gateway-cli --tls-ca certs/ca.crt \\"
echo "    --tls-cert certs/client.crt --tls-key certs/client.key ping"
