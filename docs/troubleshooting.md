# Troubleshooting replication

Start with the job ID, times in UTC, worker status, last successful checkpoint and the first error. Keep the previous configuration and evidence before restarting. Treat identifiers, exported manifests and logs as sensitive.

## The worker starts but no rows arrive

Check the selected database, publication or topic, mappings and key columns. In CDC-only mode, a quiet source may have no changes after the saved position. Check whether you needed an [initial copy](recovery.md#initial-copy-and-recovery). For Kafka, confirm the correct partition assignment. Omitting partitions selects partition zero.

For PostgreSQL, inspect the slot on the **source** with a monitoring account. Replace `demo_slot` with the pipeline's slot.

```sql
SELECT slot_name, database, active, restart_lsn, confirmed_flush_lsn
FROM pg_replication_slots
WHERE slot_name = 'demo_slot';
```

Check the database, whether a worker owns the slot and whether the position advances when new changes commit. Do not drop or advance a slot to clear an error. An expired or missing position requires [continuity checks](recovery.md) before resuming.

## The destination committed but the checkpoint failed

Stop competing writers. Preserve the checkpoint, source position and target receipts. Compare the affected keys and any side effects such as triggers. An automatic retry may repeat a write. For a guarded job use [delivery review](enterprise-controls.md#guard-cdc-deliveries). A matching [native receipt](enterprise-controls.md#native-destination-receipts) can allow a supported destination to skip a replay.

## A worker lost ownership or the catalog changed

Inspect `defnex metadata workers` and the job logs. Confirm the previous worker can no longer write before attempting a takeover. Check the direct management connection and database session lifetime. For schema changes, compare columns, keys, constraints and triggers with the reviewed baseline before approving a new digest. See [catalog review](enterprise-controls.md#guard-schema-changes).

## Kafka connection times out

Check the advertised broker addresses from the worker network. Initial discovery times out after 15 seconds. Check the server name and trust chain, then confirm that the client certificate matches its key. For SASL/PLAIN, enable TLS and provide both credentials. Check the broker log for handshake or authentication failures. See [connector settings](connectors.md#kafka-transport).

## Lag grows or the disk fills up

Compare [checkpoint age, throughput and retries](observability.md#metrics-and-opentelemetry). Check destination latency and locks before tuning batch sizes. Check retained source WAL, checkpoint storage, the transaction spool and the dead letter queue separately. Restore capacity before retrying. Deleting checkpoints or queues can destroy recovery information.

## Ask for help

Include the DefneX version, connector versions, deployment mode, reproducible steps with synthetic data and the expected and actual outcome in a [GitHub issue](https://github.com/mrtozkl/DefneX/issues/new/choose). Remove credentials, customer rows, private URLs and raw logs.
