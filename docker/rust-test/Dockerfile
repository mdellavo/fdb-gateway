FROM rust:1.88-slim-bookworm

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

# Cache dependencies — compile stubs first so deps are cached before real source
COPY Cargo.toml Cargo.lock ./
COPY build.rs ./
COPY proto/ proto/
RUN mkdir -p src/bin tests \
    && echo "pub fn _dummy() {}" > src/lib.rs \
    && echo "fn main() {}" > src/main.rs \
    && echo "fn main() {}" > src/bin/status_exporter.rs \
    && echo "fn dummy() {}" > tests/integration_test.rs \
    && cargo test --test integration_test --no-run 2>/dev/null; rm -rf src tests

COPY src/ src/
COPY tests/ tests/
RUN find src tests -name "*.rs" -exec touch {} \; \
    && cargo test --test integration_test --no-run

ENV FDB_CLUSTER_FILE=/etc/foundationdb/fdb.cluster
ENV RUST_LOG=info

CMD ["cargo", "test", "--test", "integration_test"]
