# syntax=docker/dockerfile:1
FROM rust:bookworm AS builder

WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --bin defnex

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 defnex \
    && useradd --uid 10001 --gid defnex --create-home --shell /usr/sbin/nologin defnex \
    && mkdir -p /etc/defnex /var/lib/defnex \
    && chown -R defnex:defnex /etc/defnex /var/lib/defnex

COPY --from=builder /app/target/release/defnex /usr/local/bin/defnex

USER defnex
WORKDIR /var/lib/defnex

EXPOSE 8080

ENTRYPOINT ["defnex"]
CMD ["ui", "--config", "/etc/defnex/pipeline.toml", "--secrets", "/etc/defnex/secrets.env", "--bind", "0.0.0.0:8080"]
