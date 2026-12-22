# syntax=docker/dockerfile:1

FROM rust:1.88-slim AS builder

WORKDIR /app

# Copy workspace manifests and crate sources
COPY Cargo.toml Cargo.lock* ./
COPY crates ./crates

# Build the release pgstream-server binary
RUN cargo build --release -p pgstream-server --bin pgstream-server

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system pgstream \
    && useradd --system --gid pgstream --no-create-home pgstream

COPY --from=builder /app/target/release/pgstream-server /usr/local/bin/pgstream-server

USER pgstream

ENV PGSTREAM_LISTEN=0.0.0.0:9092
ENV PGSTREAM_AUTO_MIGRATE=true
ENV RUST_LOG=info

EXPOSE 9092

ENTRYPOINT ["/usr/local/bin/pgstream-server"]
