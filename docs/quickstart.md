# Replicate PostgreSQL changes with the CLI

This command-line walkthrough uses one disposable PostgreSQL 16 instance, one publication and a local checkpoint file. To set up the same pipeline with forms and verify its restart in the browser, follow the [web console quickstart](console-quickstart.md).

## Build DefneX

Get the [DefneX source](https://github.com/mrtozkl/DefneX). When reading a development build, use the revision linked in the site header. A published release can have different commands and configuration options.

Start in the repository root with stable Rust, a C build toolchain, Docker with Linux containers, OpenSSL and Bash. On Ubuntu install `build-essential`, `cmake`, `pkg-config` and `libssl-dev`. Use a fresh shell without `DEFNEX_*` settings from another installation.

```bash
cargo build --locked --bin defnex
export PATH="$PWD/target/debug:$PATH"
defnex --version
```

## Start a disposable source

Keep the same shell for the entire tutorial. Docker chooses an unused loopback port. The PostgreSQL superuser is only for this isolated example. Use separate accounts with limited privileges in a shared environment.

```bash
export DEMO_PASSWORD="$(openssl rand -hex 24)"
export POSTGRES_PASSWORD="$DEMO_PASSWORD"
demo=$(docker run -d --rm -e POSTGRES_PASSWORD -p 127.0.0.1::5432 \
  postgres:16-alpine -c wal_level=logical)
docker port "$demo" 5432/tcp
export DEMO_PORT=$(docker port "$demo" 5432/tcp | cut -d: -f2)
work=$(mktemp -d)
cd "$work"
for attempt in {1..30}; do
  docker exec "$demo" pg_isready -h 127.0.0.1 -U postgres && break
  sleep 1
done
```

Wait for `accepting connections`. If startup fails, inspect `docker logs "$demo"` before continuing. Only the source table belongs to the publication. The slot starts retaining changes before the first insert.

```bash
docker exec -i "$demo" psql -v ON_ERROR_STOP=1 -U postgres <<'SQL'
CREATE TABLE orders (id integer PRIMARY KEY, status text NOT NULL);
CREATE TABLE orders_copy (LIKE orders INCLUDING ALL);
CREATE PUBLICATION demo_pub FOR TABLE orders;
SELECT pg_create_logical_replication_slot('demo_slot', 'pgoutput');
INSERT INTO orders VALUES (42, 'received');
SQL
```

To continue in the browser, switch to the [web console walkthrough](console-quickstart.md#before-you-start) now. Use the port Docker printed, the `postgres` database and user, and the temporary password from this shell. The tables and slot are ready. Run only one worker against `demo_slot` and return here for [Docker cleanup](#clean-up).

## Map the tables

The job reads existing changes from the slot. Each batch contains one record so `--once` has a predictable stopping point. The password stays in the environment. Bash fills in the numeric port. The backslash before each password placeholder lets DefneX resolve it when it loads the file.

```bash
cat > pipeline.toml <<TOML
pipeline_id = "demo_orders"

[engine]
batch_size = 1

[checkpoint]
path = "state/orders.json"

[source]
engine = "postgres"
host = "127.0.0.1"
port = ${DEMO_PORT}
database = "postgres"
username = "postgres"
password = "\${DEMO_PASSWORD}"
publication_name = "demo_pub"
slot_name = "demo_slot"

[target]
engine = "postgres"
host = "127.0.0.1"
port = ${DEMO_PORT}
database = "postgres"
username = "postgres"
password = "\${DEMO_PASSWORD}"

[[mappings]]
source_namespace = "public"
source_name = "orders"
target_namespace = "public"
target_name = "orders_copy"
key_columns = ["id"]
TOML
```

## Deliver the insert

```bash
defnex validate --config pipeline.toml
defnex run --config pipeline.toml --once
docker exec "$demo" psql -U postgres -Atc 'TABLE orders_copy'
defnex checkpoint inspect --path state/orders.json
```

Expect `42|received` and a checkpoint for `demo_orders`. Validation checks the configuration. The run also exercises connectivity, slot access and the target write.

## Resume and verify

```bash
docker exec "$demo" psql -U postgres -c "UPDATE orders SET status = 'shipped' WHERE id = 42"
defnex run --config pipeline.toml --once
docker exec "$demo" psql -U postgres -Atc 'TABLE orders_copy'
defnex checkpoint inspect --path state/orders.json
```

Expect a single row, `42|shipped`, and a later checkpoint. For continuous replication, omit `--once`. Stop the worker with Ctrl+C before cleanup.

## Clean up

Stop this tutorial's container even if a step failed. PostgreSQL slots can retain WAL while a worker is offline. Docker removes this disposable instance on exit.

```bash
docker stop "$demo"
unset POSTGRES_PASSWORD DEMO_PASSWORD DEMO_PORT
cd -
```

The pipeline file and its checkpoint remain in `$work` for inspection. Use a new directory for a new run. Continue with [initial copy and recovery](recovery.md#initial-copy-and-recovery), [web console setup](console.md) or [connection troubleshooting](troubleshooting.md).
