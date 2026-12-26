# Restart and recovery

Use a separate checkpoint path for each pipeline. A restart checks the pipeline ID and source engine. If the destination commits before a crash but the checkpoint has not been saved, a batch can replay. Use idempotent writes or deduplicate at the destination.

PostgreSQL uses the [logical slot's confirmed position](https://www.postgresql.org/docs/16/protocol-replication.html) when no checkpoint or explicit `start_lsn` exists. This includes retained commits from before the first connection. Use a dedicated slot for each pipeline. With a saved checkpoint DefneX rejects a different slot and refuses to create a missing one. If someone advances, drops or recreates the slot outside DefneX, check continuity and reconcile the destination before resuming.

## Preserve PostgreSQL transactions

The **Keep source transactions together** option supports [PostgreSQL, SQL Server and Oracle](enterprise-controls.md#relational-transactions). For a PostgreSQL to PostgreSQL pipeline, enable it in the UI or set these fields under `[engine]` (workspace `[jobs.engine]`).

```toml
[engine]
preserve_transactions = true
max_batch_bytes = 8388608
```

This mode is off by default. It requires `pgoutput` and a disabled dead letter queue. Each published CDC transaction becomes one PostgreSQL target transaction, even when it spans multiple SQL statements. The engine saves progress after a successful commit and acknowledges the source after saving. A single row count or timeout cannot split the transaction. `--once` processes one nonempty transaction during CDC. Initial snapshots keep their configured batch sizes.

The byte limit applies to the estimated size of each in-memory chunk. Set `transaction_spool_bytes` to a positive disk budget to spill large transactions to an encrypted temporary file. A single event must fit in memory. For protection across the target commit and checkpoint gap, provision the [target tables](../deployment/postgres/transaction-receipts.sql) and enable `transaction_receipts`. The writer checks the last mapped commit and the observed source schema across restarts. Both settings default to off. See [transaction safety, supported types and recovery procedures](transaction-recovery.md).

A partial legacy checkpoint encountered in a replayed transaction stops the job. Migrate at a confirmed transaction boundary or reconcile and resnapshot.

When PostgreSQL `pgoutput` sends a `TRUNCATE`, DefneX stops before emitting that transaction. It never automatically truncates a target. Stop automatic restarts, verify the affected relations, reconcile the target and establish a fresh consistent snapshot before continuing. This applies to every published relation, including tables outside the mapping.

- **Kafka** restores partition offsets for the configured topic. Changing the topic requires a separate checkpoint.
- **S3** expects immutable objects with increasing keys. A partial object has a one-based `record_offset`. The reader reopens it, skips the committed rows, then lists later keys. Older checkpoints lack this offset and resume after the saved key. If an older run stopped mid-object, reconcile that object with the destination before upgrading.
- **Iceberg** tracks the snapshot and row offset for each table in catalog order. Keep the checkpointed snapshot and its files available. The reader supports Defnex JSON manifests containing a single `data_file`. Missing history and unsupported manifests stop the job.
- **Initial scans** are available for the sources listed in [Initial copy and recovery](#initial-copy-and-recovery). Set `snapshot_mode = "initial_and_cdc"` or `"initial_only"` under `[engine]` (or `[jobs.engine]` in a workspace). Other sources use the default `"cdc_only"`. A scan publishes a checkpoint only at clean completion. Interrupted or batch-limited scans can replay from the beginning. A completed `initial_only` job with a checkpoint exits on restart.
- **Dead letter queue** recovery now requires a dedicated directory and the worker environment variable `DEFNEX_DLQ_KEY`. Secure any historical plaintext JSONL files separately. The worker encrypts and syncs each rejected batch before advancing the checkpoint. Use [DLQ inspection, ordered replay and retention](transaction-recovery.md#encrypted-dead-letter-queue) with a stopped pipeline. Track quarantined events with `defnex_dlq_records_total`.

## Initial copy and recovery

In **Pipelines**, choose **New pipeline** or the pencil on a stopped job. Under **Replication settings → Start mode**, select the behavior for a fresh checkpoint.

| Start mode | When to use it | Expected result |
| --- | --- | --- |
| **CDC only** | Capture changes from the source position | Streams new changes without scanning older rows |
| **Initial copy + CDC** | Load existing rows and follow later writes | Copies the starting dataset and continues streaming |
| **Initial copy only** | Run a one-time load | Stops after the copy completes |

Review the [start mode screen](ui-initial-copy.png), [map the tables and keys](console.md#visual-column-mapping), then choose **Apply changes → Validate → Save changes**. Use **Start pipeline** and open the job name to inspect the checkpoint. For an initial copy, verify an existing row at the destination. For continuous replication, also verify a change made after the copy.

For a new copy use a fresh checkpoint and an empty or reconciled target that can safely replay writes by key. Changing the mode with an existing checkpoint resumes that checkpoint. Keep mappings and source schemas stable through the handoff.

**Oracle** reads all mapped tables in primary key order at one flashback SCN. Use ordinary unquoted names and supply a source schema per mapping or one entry in `schemas`. Match the CDC schema and table filters to the mappings. Grant access to table data, primary key metadata, flashback queries, `V$DATABASE`, [GV$TRANSACTION](https://docs.oracle.com/en/database/oracle/oracle-database/19/refrn/V-TRANSACTION.html) and LogMiner. Enable supplemental logging. Retain undo for the scan and redo from the oldest open transaction through restart. Resumed mining buffers open transactions and emits committed changes only. Verify capacity for long-running transactions. An unavailable SCN or a reported gap stops replication.

**SQL Server** requires CDC, a working capture job, `ALLOW_SNAPSHOT_ISOLATION ON`, and read access to the source tables and CDC metadata. Select one capture instance per table with all key columns captured. The scan samples the [captured high LSN](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-get-max-lsn-transact-sql?view=sql-server-ver16) before reading the tables in one snapshot transaction. Asynchronous capture can replay changes already visible in that snapshot. Use an idempotent upsert target and allow CDC to catch up before comparing data. Keep CDC history for the full scan and downtime. An expired checkpoint stops the job.

**Couchbase** supports the default scope and collection for initial copy. Leave the filters empty or use `_default`. Provide access to cluster configuration, DCP and `STAT vbucket-seqno` on every active KV node. The backfill uses an independent visible sequence number for each vBucket. There is no global point-in-time view across vBuckets. The checkpoint includes empty vBuckets. Lost history, an incomplete stream or a changed UUID during backfill invalidates the copy. Reconcile the target before starting over after a rollback.

See [disposable live test fixtures](initial-copy-tests.md) to reproduce these three handoffs.

MongoDB requires a replica set (5.0+) with permission to read `local.oplog.rs` and the selected collections. Set `database` on the source and list unique unqualified `collections` (in a workspace use `jobs.source_options.collections`). Choose `initial_and_cdc` to continue after the copy. All selected collections are read in `_id` order at [one snapshot timestamp](https://www.mongodb.com/docs/manual/reference/read-concern-snapshot/). Keep collections stable and retain enough snapshot and oplog history for the scan. If the stored oplog timestamp or term is no longer present, reconcile the destination before using a new checkpoint.

To test on a disposable replica set, set `DEFNEX_TEST_MONGO` to its URI and run `cargo test -p replicator-connectors mongo_live_snapshot_and_resume -- --ignored`. The test creates and removes a uniquely named database.

PostgreSQL requires logical replication, permission to read the mapped tables, explicit source table names and non-null source key columns in `key_columns`. Specify the schema or use `public`. Use a dedicated slot and a publication covering the same tables and rows. The scan reads all mapped rows, including any rows excluded by publication filters. It uses a temporary logical slot in a read-only repeatable-read transaction. For ongoing CDC the configured persistent slot retains WAL during the scan. Provision space for both slots and monitor retained WAL after an interrupted job. The [PostgreSQL replication protocol](https://www.postgresql.org/docs/16/protocol-replication.html) describes the snapshot boundary. A standalone initial copy creates no persistent slot. Use a fresh initial-and-CDC job if continuous replication is needed later.

Kafka replays retained records from the earliest available offset through each configured partition's end captured at startup. An empty partition list selects partition 0. These boundaries are per partition. Later appends are read by CDC. As in streaming mode, null values advance the read offset without emitting a delete. Use an explicit `_cdc_op` of `DELETE` for a deletion. The reader fails if the saved next offset falls outside the retained range or a scan stalls before the captured end. Check topic retention and reconcile the destination before resetting. For records without a Kafka key or payload ID, the new generated identity combines topic, partition and offset. Reconcile older sequence-based destination keys before replaying or rolling back.

To test on a disposable broker, set `DEFNEX_TEST_KAFKA` to a broker address and run `cargo test -p replicator-connectors kafka_live_snapshot_and_resume -- --ignored`. The test creates a unique three-partition topic.

S3 lists pages until the first non-truncated page. Iceberg reads the available snapshot history once per table. These scans depend on immutable objects and do not lock the entire bucket or catalog. Empty object scans with no position are retried at the next start.

If an older S3 worker stopped mid-file, stop the worker and inspect its checkpoint. When replaying an entire object is safe for the destination, use the exact saved key. This advances the checkpoint sequence, preserves the previous file as `.bak` and schedules a read from row one. Already delivered rows can be duplicated. The command rejects checkpoints with a known partial offset.

```sh
defnex checkpoint inspect --path orders.json
defnex checkpoint replay-s3-object --path orders.json --key cdc/orders/batch_001.parquet --yes
```
