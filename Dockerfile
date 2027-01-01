# syntax=docker/dockerfile:1
FROM rust:bookworm AS builder

WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --locked --bin defnex

# Build this target separately for the optional logical backup job. Keep the
# PostgreSQL tools out of the normal console and replication worker image.
FROM postgres:19-bookworm AS backup
COPY --from=builder /app/target/release/defnex /usr/local/bin/defnex
COPY LICENSE-MIT LICENSE-APACHE /usr/share/licenses/defnex/
RUN groupadd --gid 10001 defnex && useradd --uid 10001 --gid defnex --create-home defnex
USER 10001:10001
WORKDIR /tmp
ENTRYPOINT ["/usr/local/bin/defnex"]
CMD ["metadata", "backup", "run"]

# Build writable directories outside the runtime, which has no shell or package manager.
FROM builder AS layout
RUN mkdir -p /layout/etc/defnex /layout/var/lib/defnex

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd AS runtime
COPY --from=layout --chown=10001:10001 /layout/etc/defnex /etc/defnex
COPY --from=layout --chown=10001:10001 /layout/var/lib/defnex /var/lib/defnex
COPY --from=builder /app/target/release/defnex /usr/local/bin/defnex
COPY LICENSE-MIT LICENSE-APACHE /usr/share/licenses/defnex/

USER 10001:10001
WORKDIR /var/lib/defnex

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/defnex"]
CMD ["ui", "--config", "/etc/defnex/pipeline.toml", "--secrets", "/etc/defnex/secrets.env", "--bind", "0.0.0.0:8080"]
