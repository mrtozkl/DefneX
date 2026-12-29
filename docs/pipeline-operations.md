# Operating pipelines

## Scheduled starts

Use the authenticated console connected to [management PostgreSQL](metadata-deployment.md). Upgrade the schema to v12 with `defnex metadata init` after stopping older workers and consoles and taking a verified backup. Schedules and schema baselines remain in the database across console restarts. File-only installations keep manual starts.

1. Under **Pipelines â†’ Edit pipeline**, check **Enable for automatic start** and save the workspace. Open **Schedules** with unscoped `workspace.save` and `job.start` access.
2. Select **Pipeline** and set **Next start** to a future local date and time. In **Repeat every (min)** enter `0` for a single start or a fixed interval of 1â€“525600 minutes. Use `30` for the example below. A 1440-minute interval can change local time across daylight saving transitions.
3. Choose **Save schedule**, review the time and confirm **Schedule**. Check **Next start** and **Status** in the saved schedules table. After the due time, compare **Last attempt** with **Run history**.
4. Use **Pause** to prevent future starts. To stop the current run, use [Workers](metadata-operations.md#operate-a-worker). A workspace change suspends the schedule. If you see **Review required**, review and save it for the new version.

![Schedules form and saved schedule for a sales pipeline every 30 minutes](ui-managed-schedule.png)

A running console polls about every ten seconds. Competing consoles use a locked PostgreSQL row to claim one due start at a time. A missed series of intervals produces one attempt and retains the original cadence. A worker already running, inaccessible credentials or a conflicting launch can cause a skipped attempt. If the console dies between claiming and reporting a start, check the run history before manually retrying. A claim is consumed once. A start is independent of subsequent job success.

A schedule starts the existing job with its saved cursor. It never resets the checkpoint. A completed `initial_only` job with a checkpoint returns immediately. Continuous jobs normally need one start. Avoid a second owner through CLI auto-start or a dedicated worker Deployment for the same pipeline. Restoring an agent-generated logical backup pauses launches. Review [manual restore precautions](metadata-operations.md) for raw dumps.

## Schema changes

Select **Schema changes** with unscoped `workspace.save` and `catalog.read` access. Choose a saved PostgreSQL, Oracle or SQL Server connection and enter the schema and table. Compare, review the returned column definitions, then save a baseline. Repeat **Compare** after a change to see added and removed columns, type differences and key positions. A rename appears as removal and addition.

Each baseline belongs to a workspace version, connection, schema and table. Saving reads the catalog again, checks the baseline revision and replaces the previous reference. No data rows or passwords are saved in the baseline. Empty or inaccessible results cannot become a baseline. Confirm privileges if a table appears empty. The screen performs on-demand review only. It does not execute DDL or change the worker's [transaction safeguards](transaction-recovery.md).

## Resumable PostgreSQL copy

This optional mode stages an initial copy on a PostgreSQL target. Supported sources include PostgreSQL, SQL Server, Oracle, MongoDB, Couchbase and Kafka. Set `snapshot_chunk_rows = 0` for the existing direct streaming path. Before enabling staging, provision the target tables with stable unique keys and apply [snapshot-parts.sql](../deployment/postgres/snapshot-parts.sql) **on the destination** as its owner. Grant the worker access only to the required control and mapped tables. For a dedicated worker role called `orders_worker`, use the following control grants.

```sql
GRANT USAGE ON SCHEMA defnex_control TO orders_worker;
GRANT SELECT, INSERT, UPDATE, DELETE
ON defnex_control.snapshot_plans, defnex_control.snapshot_parts TO orders_worker;
```

Supply a dedicated, random 32-byte key as 64 hexadecimal characters in the process environment variable `DEFNEX_SNAPSHOT_KEY`. Helm accepts the Secret name in `snapshotKeySecret` with a key of the same name as the environment variable. The console needs the key for scheduled and manual starts. Protect and back up this key separately. Retain it until the copy finishes.

In **Pipelines â†’ Edit pipeline â†’ Replication settings**, select **Initial copy + CDC** for a supported source and PostgreSQL target. Enter `5000` in **Rows per resumable part** to enable **Parallel writers** and **Staging limit (bytes)**. In this example choose `3` writers and `8589934592` bytes. Use one writer for Kafka or Couchbase. Set **Events per second** to `20000`. Check the mappings and target prerequisites before **Apply changes â†’ Validate â†’ Save changes**.

For a workspace file, the equivalent settings follow. Use `[engine]` for an individual pipeline file.

```toml
[jobs.engine]
snapshot_mode = "initial_and_cdc"
snapshot_chunk_rows = 5000
snapshot_parallelism = 3
snapshot_max_bytes = 8589934592
max_batch_bytes = 8388608
max_events_per_second = 20000
```

Use `initial_only` to stop after the copy. Configure explicit keyed mappings, disable schema evolution and the DLQ and keep source, mapping and target identities stable. Set parallelism to 1â€“16. Parallel parts can commit out of order, so use independent rows with distinct target keys and no cross-part ordering requirements. Plan for one extra target connection per writer. Use one writer when dependencies require order.

Use the [source-specific initial copy prerequisites](recovery.md#initial-copy-and-recovery). SQL Server uses a snapshot transaction and a CDC floor that can overlap the snapshot. Oracle uses a shared flashback SCN. MongoDB uses a replica set and a shared oplog timestamp. Keep source history available through the entire apply. Couchbase captures a separate boundary per vBucket in the default collection. Kafka captures the end of each explicit partition. Neither stream supplies a global transaction boundary. Set `snapshot_parallelism = 1` for Couchbase and Kafka to preserve the order of repeated keys. Ensure all records for a Kafka key go to one partition.

- **Capture.** A complete source scan supplies the records and the CDC boundary. DefneX maps and encrypts parts, then commits the complete staging set on the target before writing business rows. An interrupted capture restarts from a fresh snapshot. The encrypted payload ceiling defaults to 8 GiB. Each serialized part must fit in 128 MiB. Allow extra space for indexes, transaction logs and retained source WAL. Keep a consistent source slot available through handoff.
- **Apply.** Writers claim distinct pending parts. Each target transaction commits row changes and marks its part complete together, clearing its encrypted payload. A failed write rolls back both changes. Restart the same pipeline to continue pending parts. `--max-batches` can stop after a subset. A changed key or mapping blocks resume. Avoid resetting or deleting the stage while a copy is in progress.
- **Finish.** The final checkpoint includes the original boundary and total row count. Only then does the worker remove the plan and optionally start CDC. Protect the target database and the management database together during recovery. A management backup alone does not contain staged parts.

Inspect progress on the target without reading payloads.

```sql
SELECT p.pipeline_id, p.created_at, count(s.part_no) AS total,
       count(s.completed_at) AS complete, count(s.payload) AS pending
FROM defnex_control.snapshot_plans p
LEFT JOIN defnex_control.snapshot_parts s USING (plan_id)
GROUP BY p.pipeline_id, p.created_at;
```

## Kafka workers

In **Connections**, save the Kafka brokers and topic. Create two pipelines with that source, separate identifiers and separate checkpoints. Under **Source options**, enter `0, 1, 2, 3` in **Partitions** and `2` in **Worker count** on both. Set **Worker index** to `0` on the first pipeline and `1` on the second. Check both [partition assignments in the editor](ui-partitions.png), then validate and save.

For a workspace file, use the settings below on the first job and index 1 on the second.

```toml
[jobs.source_options]
partitions = [0, 1, 2, 3, 4]
partition_workers = 2
partition_index = 0
```

Worker 0 owns 0, 2 and 4. Worker 1 owns 1 and 3. Sorting the list before distribution makes the result independent of input order. Configure every index once. The workspace checks overlapping assignments among enabled sharded jobs for the same source, topic and destination. A paused worker leaves its partitions idle. Direct launches use fixed assignments. Use the pool below to move jobs between processes. Without worker settings the selected list belongs to one job. Omitting the list selects partition zero.

A saved Kafka offset vector must cover exactly the selected partitions. Before changing assignments, stop affected workers, verify retained offsets and reconcile the migration to independent cursors. Starting from a fresh cursor can replay retained records. For single-pipeline files supply the already assigned list in `source.partitions`.

### Dynamic worker pool

After installing [target fencing](enterprise-controls.md#fence-worker-writes), configure one or more enabled jobs for one Kafka connection and one PostgreSQL destination in the central workspace. Set `target_fencing = true`, `snapshot_mode = "cdc_only"` and `auto_create_target = false`. Use the same list of partitions on every job and cover every index exactly once. One job per partition gives the finest distribution. Keep the job IDs stable.

Run the same command on each member, using workspace connection IDs. Use a different metrics address for each process on the same machine.

```sh
defnex kafka-pool --source broker --target pg --metrics-bind 127.0.0.1:9911
```

Each process holds a membership lock in management PostgreSQL and checks the sorted membership about every two seconds. It gracefully releases departing jobs and tries to acquire incoming jobs. Session ownership, target fencing and the existing job checkpoint protect each handover. An interrupted write can replay. Use keyed idempotent targets. A lost database connection can take longer to detect than the polling interval. Keep a direct PostgreSQL session for each member and each local job.

A stop request holds the job out of the pool. To resume it, start it explicitly as a managed job and then return ownership by a graceful process shutdown. Avoid concurrent UI schedules and independent deployments for these jobs. Restart the pool after workspace changes. This mode distributes configured jobs across live processes. It does not discover new topic partitions or commit broker consumer-group offsets.

## Incremental reconciliation

Pause application writes, let replication catch up, then stop the managed PostgreSQL job. Use an untransformed one-to-one mapping with one matching integer primary key. Both tables must have identical names and types for all columns. Supported types are integer, smallint, bigint, text, varchar, boolean and UUID. Generated columns, always-identity columns, masking, inheritance and row-level security are excluded. Use the existing full content comparison for renamed and masked columns.

```sh
defnex metadata reconcile-window --job orders --mapping 1 --limit 500
defnex metadata reconcile-window --job orders --mapping 1 --history
defnex metadata reconcile-window --job orders --mapping 1 --every-seconds 900
```

Each call processes up to 5,000 distinct keys from the union of both tables. The default is 500. A page and its lookahead are capped at 16 MiB on each side. Use `--after` for an exclusive lower bound or `--restart` to begin again. The next invocation uses the latest saved cursor for that job, mapping and workspace version. A null next key ends a sweep. The next sweep starts at the first key. The repeating process sleeps between checks and releases ownership while sleeping. It exits on a failed check. Each window takes table share locks and can briefly block writers. Different windows have separate observation times.

Review the report ID, key range, table names and missing, changed and extra counts. History returns the latest 50 reports. Management PostgreSQL retains key boundaries, summaries and a fingerprint. Restrict access to these records and monitor growth. Periodic checks never repair data.

```sh
defnex metadata reconcile-window --job orders --mapping 1 --approve 42
```

Supply the reviewed report ID. Approval requires operator access to the CLI, the management database and target write privileges. This is explicit operator confirmation, with no separate second approver. The CLI rechecks the workspace, checkpoint and data under locks. Reports expire for approval after 24 hours. The command refuses pages with target-only keys, never deletes rows, and applies inserts and updates in one target transaction. It verifies the repaired page before commit. A consumed approval cannot be reused. If a failure leaves a report in `applying`, run a fresh comparison before taking further action.

## Rate limits

Set `max_events_per_second` under the job's engine or **Events per second** in the editor. Zero disables pacing. The worker charges one budget per delivery before a target write, shared across its parallel snapshot writers. A batch or atomic source transaction stays intact, so short windows can see bursts. Time spent capturing a snapshot and individual byte sizes are outside the event limit. Independent Kafka jobs have independent budgets. Allow for larger delays when the batch size exceeds the per-second limit.

The [PostgreSQL integration check](../scripts/check-snapshot-copy.py) covers a failed part, restart, parallel sessions, rate limiting, CDC handoff and a scheduled start through the console API. The [Kafka live test](../crates/replicator-connectors/src/kafka/source.rs) verifies independent partition assignments and resume.

## Batch sizing and bidirectional replication

| Decision | Reason | Verification before changing the design |
| --- | --- | --- |
| Keep explicit batch limits | Larger batches can improve throughput while increasing memory and commit latency. A controller must respect transaction boundaries and the last durable checkpoint. | Compare fixed limits with a bounded controller under rising lag and destination throttling. Track memory, commit latency, lag and replay counts. Reject any run that splits an atomic transaction or acknowledges an uncommitted write. |
| Keep one writable owner per key | Independent jobs can feed each other's changes back to the source. Mapping names alone cannot identify an event's origin. | Trace [downstream mappings](enterprise-controls.md#review-a-mapping). Before enabling a reverse path, prove that origin and event IDs survive updates, deletes, retries and restart on both connectors. |
| Escalate conflicting changes to the owner | Clocks can disagree. Last-write-wins can lose updates or resurrect deleted rows. | Define per-key ownership, a monotonic version and deletion markers. Replay simultaneous edits, a delete racing an insert and an offline writer returning. Both sides must converge without extra emissions. |

Active-active conflict resolution and automatic loop suppression are unsupported. Keep reverse workers stopped on overlapping datasets. Review outstanding destination writes before changing direction.
