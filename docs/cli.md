# DefneX CLI reference

Run `defnex --help` to see the commands shipped with your binary. Run `defnex <command> --help` for options. These examples assume `defnex` is on your PATH. Replace `orders-sync` with the job ID in your workspace.

## Run a pipeline

```sh
defnex validate --config pipeline.toml
defnex run --config pipeline.toml --once
defnex checkpoint inspect --path state/orders.json
```

`--config` selects a single pipeline. `--once` waits for at most one committed mini-batch. A quiet source can leave it waiting. `--max-batches N` takes precedence over `--once`. Without a limit the worker continues until stopped. See the [tested pipeline file](quickstart.md#map-the-tables).

## Run a workspace job

```sh
defnex run --workspace defnex.toml --job orders-sync --secrets secrets.env \
  --metrics-bind 127.0.0.1:9090
```

`--workspace` points to a multi-job file. `--job` selects one job. Use a separate checkpoint for each job. A worker with a metrics listener exposes `/healthz`, `/readyz` and `/metrics`. Restrict access to trusted monitoring clients.

For a [managed installation](management.md), configure the metadata connection in the process environment and import a workspace before starting a job. See [worker operation](metadata-operations.md#operate-a-worker) for standby requirements and [Kafka pools](pipeline-operations.md#dynamic-worker-pool) for partition assignment.

## Inspect management state

```sh
defnex metadata workers
defnex metadata logs --job orders-sync
defnex metadata history --job orders-sync
defnex metadata checkpoint --job orders-sync
defnex metadata versions
```

`metadata checkpoint` reads the central job position. `checkpoint inspect` reads a local file. Rolling back a workspace revision leaves its checkpoint in place.

## Find a command

| Command | Purpose | Guide |
| --- | --- | --- |
| `ui` | Edit a workspace and monitor workers in the web console | [Console](console.md) |
| `export-k8s` | Export manifests including a Secret. Protect the output | [Deployment](console.md#4-export-kubernetes-manifests) |
| `kafka-pool` | Distribute managed partition jobs | [Kafka workers](pipeline-operations.md#kafka-workers) |
| `synthetic` | Generate related rows from a PostgreSQL or Oracle connection | [Synthetic data](synthetic-data.md) |
| `upgrade-check` | Check settings and checkpoints before an upgrade | [Upgrades](upgrades.md) |
| `dlq` | Inspect, replay or reconcile a stopped job's dead letters | [Queue recovery](transaction-recovery.md#encrypted-dead-letter-queue) |
| `metadata reconcile` | Compare PostgreSQL data | [Comparison](enterprise-controls.md#compare-mapped-content) |
| `metadata delivery` | Inspect an ambiguous destination write | [Delivery review](enterprise-controls.md#guard-cdc-deliveries) |
| `metadata retention` | Inspect or configure log archiving | [Retention](metadata-operations.md#configure-log-retention) |
| `metadata backup` | Run, verify or restore a management backup | [Backup and restore](metadata-backup.md) |
| `metadata siem` | Verify and forward audit events | [Audit forwarding](siem.md) |
