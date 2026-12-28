# ---- Build stage ----
FROM rust:1.100-slim-bookworm AS builder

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

# Cache dependencies — copy manifests first, build dummy stubs, then real source
COPY Cargo.toml Cargo.lock ./
COPY build.rs ./
COPY proto/ proto/
COPY client/Cargo.toml client/build.rs client/
COPY cli/Cargo.toml cli/
COPY bench/Cargo.toml bench/

RUN mkdir -p src/bin client/src cli/src bench/src \
    && echo "pub fn _dummy() {}" > src/lib.rs \
    && echo "fn main() {}" > src/main.rs \
    && echo "fn main() {}" > src/bin/status_exporter.rs \
    && echo "pub fn _dummy() {}" > client/src/lib.rs \
    && echo "fn main() {}" > cli/src/main.rs \
    && echo "fn main() {}" > bench/src/write.rs \
    && echo "fn main() {}" > bench/src/ping.rs \
    && cargo build --release 2>/dev/null; rm -rf src client/src cli/src bench/src

COPY src/ src/
COPY client/src/ client/src/
COPY cli/src/ cli/src/
COPY bench/src/ bench/src/
RUN find src client/src cli/src bench/src -name "*.rs" -exec touch {} \; && cargo build --release --bin fdb-status-exporter

# ---- Runtime stage ----
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y wget && \
    wget -q https://github.com/apple/foundationdb/releases/download/7.3.29/foundationdb-clients_7.3.29-1_amd64.deb \
    && dpkg -i foundationdb-clients_7.3.29-1_amd64.deb \
    && rm foundationdb-clients_7.3.29-1_amd64.deb \
    && apt-get remove -y wget \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/fdb-status-exporter /usr/local/bin/fdb-status-exporter

ENV FDB_CLUSTER_FILE=/etc/foundationdb/fdb.cluster
ENV METRICS_ADDR=0.0.0.0:9091
ENV SCRAPE_INTERVAL_SECS=15
ENV RUST_LOG=info

EXPOSE 9091
CMD ["fdb-status-exporter"]
