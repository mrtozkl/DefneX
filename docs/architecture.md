# How a replication pipeline works

A pipeline links a source position, a set of mappings and one destination. A worker reads changes, maps them to the target model and saves the last position it can safely resume from. The console manages those jobs. Data travels directly through the worker.

## What happens to an order

Consider the [PostgreSQL example](quickstart.md). An application updates order 42 while the worker is offline.

1. PostgreSQL retains the change in its write-ahead log (WAL) for the logical slot.
2. A worker resumes at its checkpoint. The source connector decodes the operation, its key and its position in the source stream.
3. The mapping selects the target table, column names, key and masks. The writer applies the batch to the target.
4. DefneX saves the checkpoint after a successful write. When the source uses acknowledgements, the worker acknowledges the saved position.
5. The worker can now resume after this batch. If the checkpoint write failed, the target might already contain the order.

That last failure is why a unique key alone cannot prevent repeated trigger effects. See [transaction receipts](transaction-recovery.md#postgresql-to-postgresql) and [ambiguous deliveries](enterprise-controls.md#guard-cdc-deliveries).

## Choose a starting point

| Source state | Decision | What to verify |
| --- | --- | --- |
| Empty target, historical rows required | Start with an initial copy and continue with CDC where supported | Snapshot consistency, keys and enough log retention for the copy |
| Existing target, verified starting position | Use change data capture (CDC) from that boundary | No gap or overlap between the imported data and source history |
| Interrupted pipeline | Resume using its own checkpoint and original source | Source position still exists, target state is consistent and no other writer owns the job |
| Unknown target state | Pause and reconcile | Check applied transactions and compare the affected keys before restarting |

Snapshot boundaries differ by connector. Read [initial copy requirements](recovery.md#initial-copy-and-recovery) before selecting a mode. S3 and Iceberg read objects or snapshots. Kafka tracks partition offsets. Their positions cannot substitute for a database commit position.

## Map and mask data

A mapping relates a table, collection or stream to a destination entity. Set stable key columns for updates and deletes. Check how a sample insert, key change and delete appear at the target. The [mapping editor](console.md#visual-column-mapping) can restrict columns and apply masks to individual fields. Available strategies include `null`, `redact`, `hash_sha256`, `partial` and `email`. Check constraints and uniqueness after masking.

## Choose where state lives

| | Local files | Management PostgreSQL |
| --- | --- | --- |
| Typical use | Local trials or a dedicated worker | Shared console, schedules and multiple workers |
| Workspace | Local TOML | Versioned records shared by UI and workers |
| Resume state | Dedicated checkpoint file per pipeline | Central checkpoint and worker ownership |
| Before recovery | Preserve the configuration, secrets and checkpoint files | Back up the database and protected local files, then confirm writer ownership |

The management database is separate from the business source and target. A management backup does not recreate your destination tables or restore a lost source slot. Keep secrets, queues, backups and source history in the [recovery plan](metadata-resilience.md).

## Control write boundaries

Mini-batches use `batch_size`, `batch_timeout_ms` and `max_batch_bytes`. One batch can be smaller than a source transaction. For supported relational routes, [transaction mode](enterprise-controls.md#relational-transactions) preserves source commit boundaries. Check target-specific requirements before enabling receipts or [worker fencing](enterprise-controls.md#fence-worker-writes).

Test faults with a disposable destination. Stop a worker after a write, confirm the last checkpoint and inspect the destination before the next run. The [clean installation tests](clean-install.md) illustrate these checks.
