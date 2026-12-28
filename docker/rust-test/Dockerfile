FROM rust:1.100-slim-bookworm

RUN apt-get update && apt-get install -y \
    protobuf-compiler \
    libclang-dev \
    wget \
    && rm -rf /var/lib/apt/lists/*

# Install FDB client library (must match server version)
RUN wget -q https://github.com/apple/foundationdb/releases/download/7.3.29/foundationdb-clients_7.3.29-1_amd64.deb \
    && dpkg -i foundationdb-clients_7.3.29-1_amd64.deb \
    && rm foundationdb-clients_7.3.29-1_amd64.deb

WORKDIR /app

# ── Dependency cache layer ────────────────────────────────────────────────────
# Copy workspace manifests, build scripts and proto files; build stub sources
# so all crate deps are compiled and cached before the real source arrives.

COPY Cargo.toml Cargo.lock ./
COPY build.rs ./
COPY proto/ proto/
COPY client/Cargo.toml client/build.rs client/
COPY cli/Cargo.toml cli/
COPY bench/Cargo.toml bench/

RUN mkdir -p src/bin tests client/src client/tests cli/src bench/src \
    && echo "pub fn _dummy() {}" > src/lib.rs \
    && echo "fn main() {}" > src/main.rs \
    && echo "fn main() {}" > src/bin/status_exporter.rs \
    && echo "#[test] fn dummy() {}" > tests/integration_test.rs \
    && echo "pub fn _dummy() {}" > client/src/lib.rs \
    && echo "#[test] fn dummy() {}" > client/tests/integration_test.rs \
    && echo "fn main() {}" > cli/src/main.rs \
    && echo "fn main() {}" > bench/src/write.rs \
    && echo "fn main() {}" > bench/src/ping.rs \
    && cargo test --workspace --no-run 2>/dev/null || true \
    ; rm -rf src tests client/src client/tests cli/src bench/src

# ── Real source ───────────────────────────────────────────────────────────────

COPY src/ src/
COPY tests/ tests/
COPY client/src/ client/src/
COPY client/tests/ client/tests/
COPY cli/src/ cli/src/
COPY bench/src/ bench/src/

RUN find src tests client/src client/tests cli/src bench/src -name "*.rs" -exec touch {} \; \
    && cargo test --workspace --no-run

ENV FDB_CLUSTER_FILE=/etc/foundationdb/fdb.cluster
ENV RUST_LOG=info

CMD ["sh", "-c", \
    "cargo test --test integration_test && \
     cargo test -p fdb-gateway-client --test integration_test"]
