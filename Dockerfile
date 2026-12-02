FROM rust:1.99-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --bin ajmap-server

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/ajmap-server /usr/local/bin/ajmap-server
RUN mkdir -p /data/blobs
ENV AJMAP_BIND=0.0.0.0:8787 \
    AJMAP_DB=/data/ajmap.db \
    AJMAP_BLOBS=/data/blobs
EXPOSE 8787
HEALTHCHECK --interval=10s --timeout=3s --retries=3 CMD curl -fsS http://127.0.0.1:8787/.well-known/jmap-agents || exit 1
ENTRYPOINT ["ajmap-server"]
