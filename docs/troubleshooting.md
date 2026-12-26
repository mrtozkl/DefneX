# Troubleshooting replication

Start with the job ID, times in UTC, worker status, last successful checkpoint and the first error. Keep the previous configuration and evidence before restarting. Treat identifiers, exported manifests and logs as sensitive.

## The console will not start a pipeline

| What you see | What to check in the browser |
| --- | --- |
| No **New pipeline** or pencil | Check your [role and scope](permissions.md#console-roles-and-audit). Operators can start and stop saved jobs. Editing requires workspace access. |
| **Sample workspace** or **Unsaved changes** | Finish the connection and mapping edits. Choose **Apply changes** in the editor, then **Validate → Save changes** in the header. |
| **The saved workspace changed** | Note your edits and check **Versions** before **Reload workspace**. Reloading discards your draft. Reapply the edits to the latest revision. |
| **Managed by another worker** | Open **Workers**, select the pipeline and find its latest run. Check ownership before requesting a stop. |
| **Stopping** or **Status unavailable** | Use **Refresh status**. Wait for the current owner to exit or reconnect before retrying. |
| **Error** after starting | Select the pipeline name for the error and checkpoint. On a managed console, compare **Run history** and **Worker logs** for that run. |

## The worker starts but no rows arrive

In **Pipelines**, select the job name. Check the source and target under **Mappings**, then record the **Checkpoint** position. Commit a known source change and [check Metrics](observability.md#read-the-metrics-screen). Reopen the details panel to read the latest checkpoint. Keep the saved position intact while investigating.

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
