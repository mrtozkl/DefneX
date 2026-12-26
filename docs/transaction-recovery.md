# CDC transaction safety and dead letter recovery

## PostgreSQL to PostgreSQL

Use a dedicated publication, slot and pipeline ID. Start at a verified transaction boundary. The settings below apply to pgoutput CDC. Initial copies still use snapshot batches.

In **Pipelines → Edit pipeline → Replication settings**, select **Keep source transactions together**. For a PostgreSQL pair this reveals **Transaction spill limit** and **Verify target transaction receipts**. Keep the dead letter queue off. Provision the receipt tables described below before enabling verification. Choose **Apply changes → Validate → Save changes**, then test a multi-row commit in an isolated destination.

The following example uses a 256 MiB spill limit. Put the same fields under `[jobs.engine]` for a workspace.

```toml
[engine]
preserve_transactions = true
max_batch_bytes = 8388608
transaction_spool_bytes = 268435456
transaction_spool_dir = "/var/lib/defnex/spool"
transaction_receipts = true
```

The default spool limit is zero and receipts are off. Both options require transaction mode, fixed target columns and the dead letter queue disabled. The pipeline editor offers the spill limit and receipt switch. Set the directory in TOML or Helm. Create it first with permissions restricted to the worker. Omitting the directory uses the OS temporary directory. In containers use a disk-backed mount with enough free space for all concurrent jobs.

**Memory and disk.** The worker estimates decoded event sizes. A transaction larger than the memory threshold spills chunks to one encrypted [temporary file](https://docs.rs/tempfile/latest/tempfile/fn.tempfile_in.html) per active source. Its key lives in the process. The disk budget counts the encoded data, authentication tags and record headers. An individual event must fit `max_batch_bytes`. Leave additional memory for decoding, serialization, mapping, database buffers and the process itself. This setting cannot guarantee a process-wide memory ceiling.

On COMMIT the writer reads chunks sequentially inside a single destination transaction. A transient retry rereads from the first chunk. Cancellation, a missing COMMIT, a corrupt chunk, quota exhaustion or a failed target statement prevents the checkpoint and source acknowledgement. A lost process reloads the transaction from WAL. The temporary file closes after delivery or failure. Monitor slot lag and free space before retrying a large transaction.

**Target-side receipts.** Before enabling `transaction_receipts`, have the target database owner apply [the receipt schema](../deployment/postgres/transaction-receipts.sql) in the **business destination**. For example, grant a dedicated writer role these privileges.

```sql
GRANT USAGE ON SCHEMA defnex_control TO replicator_writer;
GRANT SELECT, INSERT, UPDATE ON defnex_control.transaction_receipts TO replicator_writer;
GRANT SELECT, INSERT ON defnex_control.source_relations TO replicator_writer;
```

Exclude this schema from publications and user mappings. A locked row keeps the last commit LSN, slot and digest of the mapped records for each pipeline. The receipt commits with the destination DML. If checkpoint storage fails after commit, the next attempt verifies the complete replay and skips destination DML for a matching receipt. Chunk size can change. A different slot, older commit or mismatched digest stops the job. Keep the target tables and control schema together during backup and restore.

Receipts cover the commit-to-checkpoint gap for this CDC path. They cannot establish that an independently restored source has the same identity or that a slot has retained all required WAL. Keep the original source and target identities stable. External side effects outside the PostgreSQL transaction, snapshots and other connectors require their own reconciliation and replay strategy.

**Schema changes.** In transaction mode use a primary key or an explicit replica identity index. The decoder checks relation layout, tuple width and key availability. It accepts supported built-in boolean, integer, OID, floating, numeric, text, character, bytea, UUID, date, timestamp and JSON types. Unsupported OIDs, missing keys, unresolved unchanged TOAST data and key changes stop the transaction. With receipts enabled each observed relation is also bound to its OID, namespace, name, column order, names, type OIDs, modifiers and key flags across restarts. The first accepted commit establishes the baseline.

PostgreSQL publishes [relation and row messages](https://www.postgresql.org/docs/16/protocol-logicalrep-message-formats.html). These checks run when changes become visible through pgoutput. DDL that leaves the published layout unchanged may go undetected. They do not propagate DDL. Before an intentional change, stop writers, compare schemas, migrate the destination and reconcile the affected data. Preserve existing receipts. For a new baseline use a new pipeline identity, dedicated slot and consistent snapshot after review.

## Encrypted dead letter queue

After provisioning the key and directory below, open **Pipelines → Edit pipeline → Replication settings**. Choose **Enable dead letter queue**, enter the worker's **Encrypted DLQ directory** and save the workspace. Check **Metrics → Worker activity → DLQ** for rejected records. Use the [offline recovery commands](#inspect-and-replay-one-batch) for inspection and replay.

Use this mode for jobs that can tolerate skipping a failed batch. Successful later writes can overtake a quarantined change. Verify destination ordering and conflicts before replay. Transaction preservation rejects DLQ mode.

```toml
[engine.dlq]
enabled = true
path = "/var/lib/defnex/quarantine/orders"
```

- Give each pipeline an exclusive, persistent directory. Supply a private random 32-byte key as 64 hexadecimal characters in the worker process environment variable `DEFNEX_DLQ_KEY`. Keep a separate recoverable copy in the secret manager. CLI `--secrets` resolves connector placeholders. The DLQ key comes from the process environment. Helm accepts `dlqKeySecret` with key `DEFNEX_DLQ_KEY`. Compose passes the variable to the console that hosts jobs.
- Use a new directory for legacy JSONL migration. The default directory uses a digest of the pipeline ID. Losing the key prevents replay.
- The worker encrypts the original events with [authenticated encryption](https://docs.rs/ring/0.17.14/ring/aead/struct.LessSafeKey.html) and writes a file per batch. It stores the error category, omitting raw driver messages. A missing key, invalid record, persistence failure or encoded record larger than 128 MiB stops progress. Keep the directory, adjacent lock and backups on storage with reliable locking and restricted write access. Protect against file deletion or replacement with independent backups.
- The worker can advance its main checkpoint after durable quarantine. A queue is local to its volume. Stop all job owners and standby workers before operating on it. Use the same pipeline, credentials, directory and key. A file lock protects the shared path while the worker or recovery command holds it.

### Import JSONL and rotate keys

Stop every owner of this volume and keep an independent backup. Set the configured DLQ path to an unused directory. Provide `DEFNEX_DLQ_KEY` through the process secret store.

```sh
defnex dlq --config orders.toml import-legacy --input /secure/legacy/orders.jsonl
defnex dlq --config orders.toml inspect
```

Import validates the complete newline-terminated file, pipeline, engine, increasing batch numbers and event counts, then reads back the staged encrypted records before publishing the directory. Every imported batch starts as `uncertain`. Reconcile each batch in order. The old plaintext remains in place. Restrict and retire that copy under the applicable retention policy.

For rotation, supply the current key and a distinct 64-hex-character `DEFNEX_DLQ_NEW_KEY`. Select an unused directory outside the current queue.

```sh
defnex dlq --config orders.toml rotate-key --output /secure/queues/orders-next
```

The command preserves order, states and timestamps and verifies the new queue before publishing it. It keeps the original path and key active. Switch the configured path and `DEFNEX_DLQ_KEY` together, remove the temporary new-key variable and run `inspect` before restarting. Confirmation IDs change with re-encryption. Prevent both copies from being replayed.

### Inspect and replay one batch

```sh
defnex dlq --config orders.toml inspect
defnex dlq --config orders.toml replay --confirm-id "$HEAD_ID"
```

Replace `--config orders.toml` with `--workspace workspace.toml --job orders` or `--job orders` for a management workspace. Inspect returns record IDs, state, sequence, times, event counts, engine names and error categories. It never returns the original rows or column values. Confirm the current destination and mapping before replay. The ID must match the oldest unresolved entry and changes with each state transition.

Replay uses the current mapping and configured writer. It does not advance the main pipeline checkpoint or issue a source ACK. A write enters `uncertain` before calling the target. On success the record becomes `applied`. A failure or crash can leave the outcome unknown. Inspect the target, reconcile any partial side effects, then choose one command with the new ID.

```sh
defnex dlq --config orders.toml resolve --confirm-id "$CURRENT_ID" --outcome applied
defnex dlq --config orders.toml resolve --confirm-id "$CURRENT_ID" --outcome retry
```

Use `applied` after verifying all changes. Use `retry` only after confirming the batch can be submitted safely. This returns the record to `pending` and issues a fresh ID for a separate replay. Later entries stay blocked until the head is resolved.

### Retention

Preview and then explicitly execute cleanup on a stopped queue. The default is 30 days from the applied state. The minimum is one day. Pending and uncertain records never expire. Schedule this command in an offline maintenance window if required.

```sh
defnex dlq --config orders.toml prune --older-than-days 30
defnex dlq --config orders.toml prune --older-than-days 30 --execute
```

The [PostgreSQL integration exercise](../scripts/check-pg-transactions.py) runs against a disposable PostgreSQL 16 instance. It checks rollback across disk chunks, a failed checkpoint after target commit, duplicate-trigger prevention, schema drift and ordered recovery with encrypted files.
