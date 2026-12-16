# syntax=docker/dockerfile:1
# =============================================================================
# Multi-stage Dockerfile for all CryptoPulse Rust binaries.
# Select the service to build with:  --build-arg BIN=cryptopulse-api
# (cryptopulse-producer | cryptopulse-consumer | cryptopulse-anomaly-detector | cryptopulse-api)
# =============================================================================

FROM rust:1-bookworm AS builder
WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

ARG BIN=cryptopulse-api
RUN cargo build --release --locked --bin "${BIN}" \
    && cp "target/release/${BIN}" /src/cryptopulse-bin

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /src/cryptopulse-bin /usr/local/bin/cryptopulse
ENV RUST_LOG=info
ENTRYPOINT ["/usr/local/bin/cryptopulse"]
