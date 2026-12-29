# Manage workspaces, workers and logs in PostgreSQL

If your managed console is already running, go to [Versions](#save-or-restore-a-revision), [Workers and Run history](#operate-a-worker), [Log retention](#configure-log-retention), [External archive](#copy-archives-to-s3-or-minio) or [Backups](metadata-backup.md#backups-in-the-console). The screenshots use sample records.

Use the [deployment guide](metadata-deployment.md) to configure one management database per installation. The UI and every worker need the same management settings and a session that stays on one PostgreSQL backend. Leave all `DEFNEX_METADATA_*` settings unset for file mode.

The managed console requires authentication before it can migrate the database or start a job. Set `DEFNEX_AUTH_ENABLED=true` or pass `--auth-enabled`. Configure a local account using `DEFNEX_UI_USER` and `DEFNEX_UI_PASSWORD`, or supply `DEFNEX_LDAP_URL` and `DEFNEX_LDAP_BIND_DN_TEMPLATE`. Assign [roles or LDAP group permissions](permissions.md) before starting the UI. The CLI worker only needs database and connector credentials.

## Upgrade or initialize

1. Stop workers and consoles, including automatic restarts. Back up the management database, workspace, secret bindings, local checkpoints, audit files and DLQs together. Check that the source can still serve the saved positions.
2. Use the existing schema owner to run `defnex metadata init`. It needs database CONNECT and CREATE privileges and ownership of the existing objects. Initialization creates schema version 12 or migrates versions 1 through 11 in a transaction. The [session registry](console-security.md) requires a fresh sign-in for upgrades from version 6 or earlier. [SIEM capture](siem.md) is optional. Allow time and disk space to build the retention indexes. Existing checkpoints and runs remain available. Historical runs can lack version or event details. Avoid mixed versions during the rollout.
3. For a file installation, [import the verified checkpoints](management.md#migrate-file-checkpoints) before starting any worker. A workspace import alone does not copy checkpoints.
4. Seed the workspace once from the machine with the complete configuration and access to the credentials. The following example assumes the database has no published workspace.

```sh
defnex metadata workspace-import --path defnex.toml --secrets secrets.env --expected-version 0
defnex metadata versions
defnex metadata checkpoint --job orders
defnex run --job orders --secrets secrets.env
```

The first UI or `run --workspace defnex.toml --job orders` can also import an existing TOML when the workspace is empty. After publication, the database is authoritative even when the seed file changes. A Helm ConfigMap update alone cannot publish a new revision. `run --config` still reads a single pipeline from disk and records central progress when metadata is enabled.

Provision the secret bindings on each relevant machine or pod. Prefer explicit `${NAME}` or `${file:/protected/path}` references before importing. New literal credentials and masking salts are moved into the publishing process's protected secrets file. Deploy those new bindings separately to each process that needs them. A read-only mount cannot accept new literals. Keep old bindings through the rollback window. A failed publication can leave an unused binding. Restrict access to backups, environment files and database views. Connection names, hosts, mappings and reference names remain visible.

## Save or restore a revision

1. Stop affected pipelines. In **Versions**, find the row marked **Loaded** and check its user, time and pipeline count. For a normal edit, use **Connections** or **Pipelines**, then **Apply changes → Validate → Save changes**. Return to **Versions** to check the new number.
2. If another administrator saved first, note any unsaved work before choosing **Reload workspace**. **Discard and reload** replaces your local edits. Compare the latest saved configuration with the changes you intended to make.
3. To undo a saved change, open **Versions** with a clean workspace. Select **Restore** beside the earlier revision, verify the version number and confirm **Restore**. Check **Restored from** on the new **Loaded** row.
4. Review connections, secret bindings and checkpoint compatibility before restarting. Revisit [Schedules](pipeline-operations.md#scheduled-starts) after a save or restore. Restoring configuration leaves source positions and destination rows unchanged.

Each save appends a row to `defnex.workspace_versions`. The latest version supplies the `current_workspace`, `connections`, `workspace_jobs` and `mappings` views in schema `defnex`. The console's **Versions** page lists up to 100 revisions with the author and timestamp. CLI imports use actor `cli` and initial file loading uses `bootstrap`.

Stop jobs affected by a connection, mapping or job change. Review the current version before publishing. In this example version 1 is current before the import and version 2 before the restore.

```sh
defnex metadata workspace-import --path reviewed.toml --secrets secrets.env --expected-version 1
defnex metadata rollback --version 1 --expected-version 2 --secrets secrets.env
```

This restores version 1 as version 3. It verifies the old credential references. It leaves checkpoints, source slots and target data unchanged. Review cursor compatibility before restarting, particularly when changing the source or destination. To revert the database schema itself, stop all writers and restore a compatible database backup and its matching credentials. Review any progress since the backup before restarting.

### Console API

| Request | Permission | Behavior |
| --- | --- | --- |
| `GET /api/workspace` | `console.read` | Masked workspace and current version. Zero means unpublished. File mode uses null. |
| `PUT /api/workspace` | `workspace.save` | Send the workspace object and the loaded version as a quoted `If-Match` header. |
| `GET /api/workspace/versions` | `workspace.save` | Revision summaries, newest first. |
| `POST /api/workspace/rollback` | `workspace.save` | Send `{"version":1}` and the current version in `If-Match`. |
| `GET /api/workers` | `console.read` | Latest run per pipeline, including heartbeat and takeover details. |
| `GET /api/jobs/orders/history` | `console.read` | Latest 50 runs for this job. |
| `POST /api/jobs/orders/stop` | `job.stop` | Send `{"run_id":42}` to request a stop for that run only. |
| `GET /api/audit`, `GET /api/logs` | `audit.read` | Recent console requests and worker events respectively. |
| `GET /api/retention` | `audit.read` | Policy, storage, next due time, last attempt and `cleanup` including its own version and active holds. |
| `POST /api/retention/preview` | `retention.manage` | Count eligible records using the submitted policy without saving. |
| `PUT /api/retention` | `retention.manage` | Replace the policy. Send the complete `policy` object including the current policy version. |
| `POST /api/retention/archive` | `retention.manage` | Move one batch with the saved policy. Send the current policy version, for example `{"version":2}`. |
| `POST /api/retention/export` | `retention.manage` | Send one batch of archived records to the server's S3 destination. Send the same version object as for a local archive. |
| `POST /api/retention/cleanup/preview` | `retention.purge` | Count eligible and held records using `{"version":1,"days":90}`. Use the current `cleanup.version` for all cleanup and hold requests. |
| `PUT /api/retention/cleanup` | `retention.purge` | Save cleanup settings with `{"version":1,"enabled":false,"days":90}`. |
| `POST /api/retention/cleanup/run` | `retention.purge` | Authorize one permanent deletion using the saved window and preview values, for example `{"version":2,"batch_id":17,"records":12}`. |
| `POST /api/retention/holds` | `retention.hold` | Place a hold with `{"version":3,"scope":"job","job_id":"orders","case_ref":"REF-42"}`. Omit `job_id` for other scopes. |
| `POST /api/retention/holds/release` | `retention.hold` | Release one hold with `{"version":4,"id":1}`. |

For a managed save or rollback at version 2 use `If-Match: "2"`. A missing precondition returns HTTP 428. Conflicts return HTTP 409. Reload and review changes before resubmitting. An old stop request cannot stop a replacement worker.

## Operate a worker

1. Open **Workers**. Filter by **Active** or search for the pipeline. Check the run number, workspace version and **Last heartbeat**. Select the pipeline name to open **Run history**.
2. Match the run number and compare **Events**, **Batches**, **Errors** and **DLQ**. An interrupted run can have a successor marked **Took over from**. Check the successor before restarting anything.
3. Open **Worker logs** and search for the pipeline. Match the **Run** column and filter by **Warning** or **Error**. Switch **Live** to **Archive** for older records. Change the same selector in **Run history** to see the archived counters.
4. If a stop is necessary, return to **Workers** and select **Stop this run**. Verify the run number before confirming **Stop**. Refresh until it finishes. **Start pipeline** launches the saved job from the console. Check your external supervisor before starting a replacement.

![Run history filtered to the sales pipeline with an interrupted run and one error](ui-managed-history.png)

The corresponding CLI queries use the pipeline ID.

```sh
defnex metadata workers
defnex metadata history --job orders
defnex metadata logs --job orders
```

The **Workers** page requests cooperative shutdown. Workers check for requests during heartbeat updates every five seconds. Wait for a terminal state before making changes. A service manager can restart a stopped process. Disable that restart policy for planned maintenance.

For a continuous job, start a second process with the same version and bindings after the primary has a valid checkpoint.

```sh
defnex run --job orders --standby --secrets secrets.env
```

The standby stays unready while waiting. It polls every two seconds. If the primary loses its PostgreSQL session, the standby must acquire the job lock and recheck the run, version, stop flag and checkpoint. A deliberate stop, terminal error, missing checkpoint or replacement owner prevents takeover. Re-arm the standby after changes or takeover. This is opt-in worker failover. Helm does not start a standby automatically.

After 0.1.0, a standby already watching a run can reconnect to the management writer endpoint for up to three minutes after a connection loss or polling timeout. It keeps the original run ID and workspace version. The retry applies only to the read-only watch. An active worker, a failed lock acquisition or an uncertain target write still needs the normal recovery checks. In 0.1.0 a lost watch connection can end the standby process.

After a database failover, isolate the previous primary and confirm that the writer service points only to the promoted instance. In **Workers**, check the previous run, its replacement and the latest checkpoint. If the standby exited, check for a deliberate stop, configuration changes and unresolved writes before re-arming it. Never start another writer to work around an unresolved delivery.

PostgreSQL must remain available. By default a target operation already in flight can still commit after ownership is lost. Allow for replay and use idempotent writes. Enable [target fencing](enterprise-controls.md#fence-worker-writes) on a pre-provisioned PostgreSQL target to reject stale writes after takeover. Database failover is configured separately.

## Read audit and worker logs

- **Audit log** reads `defnex.audit_events` across consoles. Redacted request events go to the local audit output first. The additional database write has a two-second budget. A failure emits a warning and can leave a gap in the database. There is no automatic backfill. The viewer returns at most 500 events with a 2 MiB payload budget.
- **Worker logs** reads `defnex.worker_logs` from durable run records. It shows up to 500 recent events, including start, takeover with the previous run ID, first observation of running, batch errors or DLQ activity, remote stop requests and termination. Interruption time is the last heartbeat. Inspect run history for counters. The database stores error categories and excludes raw process output, SQL and row payloads.
- These limits affect reads only. Switch from **Live** to **Archive** on the audit, worker log and run history pages or append `?archive=true` to their GET endpoints. Both views enforce the same permissions and read limits. Scheduled batches and CLI retention changes also generate audit entries. The log does not cover every CLI command.

## Configure log retention

Open **Operations → Log retention** with an administrator account, or grant both `audit.read` and `retention.manage` to a trusted group. An auditor with only `audit.read` can inspect the policy.

1. Under **Retention policy**, set **Keep audit events live (days)** and **Keep finished runs live (days)**. Set the batch limit and interval. Leave **Automatic archiving** off to start manually.
2. Choose **Preview**. Check **Eligible now** against the intended windows. After a change, choose **Save policy** and confirm. Previewing alone leaves the saved policy and records unchanged.
3. For a manual test, select **Preview** again with the saved values. If records are eligible, choose **Archive one batch → Archive batch**. Check **Log storage → Last batch**, then open **Run history** or **Audit log** and switch to **Archive**.
4. To schedule future batches, select **Automatic archiving**, preview and save the policy. Check **Next scheduled run**. If you see a version conflict or a busy operation, refresh before retrying.

![Manual retention policy with a preview of eligible audit events and finished runs](ui-managed-retention.png)

| Setting | Initial value | Allowed range |
| --- | --- | --- |
| Automatic archiving | Off | On or off |
| Audit events | 90 days | 1–36,500 days |
| Finished runs and their worker events | 90 days | 1–36,500 days |
| Batch limit per category | 1,000 | 1–10,000 |
| Interval | 60 minutes | 1–10,080 minutes |
| Combined storage warning | 1,024 MiB | 1–1,048,576 MiB |

Each day is 24 elapsed hours on the PostgreSQL clock. Audit age starts at insertion. Worker events move together based on the run's finish time. Unfinished runs, the latest run of every job, workspace versions and checkpoints stay live. A successor can point to a predecessor in either store via `takeover_of`. Local audit files and DLQs have separate lifecycles.

The console server checks for due work every 30 seconds, including when no browser is open. Saving an enabled policy makes the next batch due immediately. Each attempt starts the next interval, including a manual batch while enabled. A row lock coordinates multiple consoles. An archive conflict rolls back both categories. Inspect the last error, resolve the database issue and retry. A connection failure can prevent the attempt from being recorded. A missed interval resumes with one batch. Increase the batch size or shorten the interval if eligible records accumulate faster than the scheduler moves them.

For CLI use, first inspect the policy version. These examples assume an unchanged initial policy at version 1. The preview counts all eligible records, which can exceed the batch size.

```sh
defnex metadata retention status
defnex metadata retention preview --audit-days 90 --run-days 30
defnex metadata retention configure --expected-version 1 --enabled true --audit-days 90 --run-days 30 --batch-size 1000 --interval-minutes 60 --warn-mib 1024
defnex metadata history --job orders --archive
defnex metadata logs --job orders --archive
```

In a worker-only deployment, schedule `defnex metadata retention tick` through your existing scheduler, for example once per minute. It skips disabled, busy or future batches. Workers do not run this timer. With version 2, `defnex metadata retention archive --expected-version 2` forces one batch even if the schedule is disabled. To pause future batches run `defnex metadata retention configure --expected-version 2 --enabled false`. This increments the policy version. Policy versions are independent of workspace revisions.

### Copy archives to S3 or MinIO

1. Provision an isolated bucket or prefix and configure the [server environment or Helm Secret](metadata-deployment.md#optional-s3-or-minio-log-export) on each console and any CLI scheduler. Use the same destination on every replica. The service must accept conditional PUT with `If-None-Match: *` and allow GET for verification. Use HTTPS and restrict the credential to the chosen prefix. Configure encryption and retention on the storage service. Gzip only compresses data.
2. Open **Operations → Log retention**. The external section reports pending audit events and runs, verified objects and compressed bytes. It also shows the last verification, errors and scheduled retries. An existing enabled policy starts exporting as soon as the destination is configured. To inspect the backlog first, turn off automatic archiving before configuring the destination.
3. Under **External archive**, check **Pending audit events** and **Pending runs**. With pending records and no unsaved policy edits, choose **Export one batch → Export batch**. If the section says **Not configured**, check the console server settings in step 1. If both pending counts are zero, check [when live records enter the PostgreSQL archive](#configure-log-retention).
4. Check **Verified objects**, **Verified records**, **Compressed size** and **Last verification**. Export keeps the PostgreSQL archive copies. Both manual actions work with scheduling off.
5. Enable automatic archiving to export on the saved interval. The CLI scheduler uses the same `retention tick` command. PostgreSQL coordinates concurrent exporters. An upload does not hold a database transaction open. A failed transfer leaves its compressed bytes in PostgreSQL for the next attempt. Automatic retries wait one minute initially and back off to one hour. A failure in one category does not block the other category.

![External archive with pending records, two verified objects and the manual export action](ui-managed-export.png)

For a manual CLI check, supply the same environment as the console. Replace `2` with the policy version from `status` and `17` with a verified batch ID from `objects`.

```sh
defnex metadata retention status
defnex metadata retention export --expected-version 2
defnex metadata retention objects
defnex metadata retention verify --batch-id 17
```

**File format.** A batch produces at most one file per category. Each file respects the configured record limit and an 8 MiB uncompressed budget. Oversized records stop that category and remain in PostgreSQL. Files contain UTF-8 JSON Lines with a trailing newline per record. The default keys are `defnex/logs/audit/<sha256>.jsonl.gz` and `defnex/logs/runs/<sha256>.jsonl.gz`. Each line carries `format` equal to `defnex.logs.v1`, the `kind` and the archived PostgreSQL row in `record`. For audits, `record.payload` retains the original redacted JSON text. For runs, `events` contains the ordered worker transitions. The files exclude workspace snapshots, credentials, raw worker output and checkpoints.

**Verification and recovery.** DefneX reads the object back and checks its compressed byte length and SHA-256 before marking the batch verified. If a response is lost, retry uses the saved bytes and key. An existing object must pass the same check. Each destination tracks exported record IDs, including late arrivals. Changing the endpoint, bucket or prefix can backfill records still in PostgreSQL. Copy older objects separately before retiring a destination. Rotating credentials for the same destination reuses its receipts.

`objects` lists the newest 100 receipts. Use `verify` to recheck an individual stored object. A failed recheck leaves a warning until a successful check of that batch. Check read access and restore the original object from a trusted copy if necessary. Reverification is explicit. An empty export cannot clear a previous verification failure. Export leaves PostgreSQL copies intact. Configure cleanup separately.

### Clean up PostgreSQL archives and place holds

**Automatic cleanup starts off.** The initial window keeps PostgreSQL archive copies for 90 days after `archived_at`. Set 1 to 36,500 elapsed days independently of the live windows. Deletion removes the selected rows from PostgreSQL history and any worker events derived from those rows. Live records, checkpoints, export receipts, S3 objects and local files remain in place. DefneX has no automatic import from S3. Test a database restore before authorizing deletion.

1. Open **Operations → Log retention**. Administrators have both cleanup permissions. For delegated access, grant `audit.read` to see the page and either `retention.hold` to manage holds or `retention.purge` to manage cleanup. CLI operators use the management database credentials directly. Restrict that access separately.
2. Review **Legal holds** first. A hold covers existing and future matches until release. Choose all records, all audit events, all runs with their worker events, or one exact pipeline ID. A pipeline hold matches runs and audit references in `job_id`, `target.job_id`, `resources.pipelines` and pipeline entries in `changes`. Use a broader hold for records without these identifiers. Overlapping holds remain effective until every matching hold is released. Enter only an opaque case reference of 1–80 ASCII letters, digits, periods, underscores or hyphens. Operators with audit access can read it.
3. Select **Preview cleanup**. Counts cover old PostgreSQL rows with a verified receipt at the current destination. Held rows are counted separately. Each attempt processes at most one object, up to the main policy's batch limit. **Delete one batch** uses the saved window even when scheduling is off.
4. To automate, enable automatic archiving, review the destination on each console, then enable **Automatic cleanup**, preview and save. The first check is due immediately. The console and `metadata retention tick` use the main interval. Disabling automatic archiving also disables automatic cleanup. Changing the storage destination pauses deletion while the saved destination differs. Disable cleanup, review the new destination and enable it explicitly.

These CLI examples assume a new cleanup policy. Use the latest cleanup version after a change, hold, release or successful deletion. Replace the example hold ID with the returned ID. Releasing a hold can allow deletion at the next check.

```sh
defnex metadata retention cleanup status
defnex metadata retention cleanup hold --expected-version 1 --scope job --job orders --case-ref REF-42
defnex metadata retention cleanup preview --days 90
defnex metadata retention cleanup release --expected-version 2 --id 1
defnex metadata retention cleanup preview
```

For a manual deletion, use `version`, `batch_id` and `records` from a fresh preview of the saved window. For example, `defnex metadata retention cleanup run --expected-version 3 --batch-id 17 --records 12 --confirm` deletes up to 12 confirmed rows from batch 17. To schedule cleanup, use `defnex metadata retention cleanup configure --expected-version 4 --enabled true --days 90` with the current version. Set `--enabled false` to pause it.

Every deletion requires a fresh GET, a matching byte length and SHA-256, a valid gzip JSONL batch and an exact match with each selected PostgreSQL record and its worker events. A short transaction checks the policy, holds and receipt again and commits the deletion and audit entry together. If a hold changes during download, refresh the preview. If a remote check fails, the affected batch is excluded until a successful `metadata retention verify --batch-id 17` for that batch. Investigate local differences before retrying.

**Scope of protection.** Holds affect DefneX cleanup of PostgreSQL copies only. Configure retention, object locks, access restrictions and backups separately at the storage service. A successful read only confirms the object's contents at that point in time.

### Storage and alerts

Rows move to `defnex.audit_events_archive` and `defnex.pipeline_runs_archive`. Read archived worker transitions through `defnex.worker_logs_archive`. IDs and original payloads are preserved. Cleanup can permanently remove these copies. PostgreSQL can reuse space after vacuuming, so the reported file size may stay high. Budget for both stores, indexes, WAL and backups. The console warning covers live and archive tables, cleanup settings, holds, external batch receipts, pending gzip payloads, indexes and TOAST. It excludes remote objects, other tables and available disk space.

The console caches aggregate gauges on each scheduler check. Scrape `/metrics` for `defnex_log_storage_bytes` by `store`, `defnex_log_storage_warning`, `defnex_log_monitor_up`, `defnex_log_archive_failed` and `defnex_log_archive_overdue`. Overdue means the scheduled time passed more than two minutes ago. With the managed console, Helm's `prometheus.alerts.enabled=true` adds `DefnexLogStorageHigh` and `DefnexLogArchiveUnhealthy`. Configure discovery for the UI service. The latter rule uses `prometheus.alerts.unavailableFor` to allow for transient failures.

For external exports, `defnex_log_export_failed` reports invalid configuration, an unsuccessful transfer or an unresolved verification failure. Helm adds `DefnexLogExportFailed` when the export Secret and alerts are enabled. Review the **External archive** section and the receipt for the affected batch.

`defnex_log_cleanup_failed` reports a failed cleanup attempt or a cleanup more than two minutes overdue. The managed UI alert `DefnexLogCleanupFailed` uses the same grace period. Review the last cleanup error, destination match and verification status. A failed object check also keeps the export alert active until the batch passes `verify`.

### Back up and check a restore

For automatic uploads to S3 or MinIO and restoration into an empty database, use the [scheduled database backup guide](metadata-backup.md). The manual procedure below is also available for a local logical dump.

Stop writers and pause scheduling. Back up the entire management schema, the roles and all external credential bindings. Use a protected backup destination and a fresh isolated restore database owned by the management role. The examples use preconfigured PostgreSQL service profiles and an existing, secure target directory. Keep the restore isolated from production workers and data endpoints.

```sh
pg_dump --format=custom --schema=defnex --exclude-table-data=defnex.ui_sessions --exclude-table-data=defnex.login_windows --file=/protected/defnex.dump --dbname=service=defnex
pg_restore --single-transaction --exit-on-error --no-owner --no-privileges --dbname=service=defnex_restore /protected/defnex.dump
```

Connect as the restore database owner and reapply the required access grants. Point `DEFNEX_METADATA_*` at the isolated restore before using DefneX. Verify the policy, checkpoint for each pipeline, archive counts and representative worker events. A raw dump retains the due times of job schedules and maintenance timers. Before starting a console on a manually restored management database, isolate outbound connections, review the saved schedules and run `UPDATE defnex.job_schedules SET next_run=NULL, outcome='paused', revision=revision+1` on that isolated database to pause pending launches. Expire prior approvals there with `UPDATE defnex.reconcile_reports SET state='expired' WHERE state IN ('review','applying')` before making the database available. Keep scheduling disabled until the restored installation is ready. Isolate any [SIEM sender](siem.md#operations-and-recovery) before starting a manually restored database. The [CI restore check](../scripts/check-metadata-recovery.py) exercises the version 2 to version 11 upgrade, scheduled archival, logical dump and restore, active holds and verification of the original external objects from the restored database. Reconcile holds created after the backup before re-enabling cleanup. Keep S3 credentials out of a test restore until you intend to use its configured destination. For recovery drills see [agent-managed logical backups](metadata-backup.md) and [WAL recovery and failover](metadata-resilience.md).

## Compare PostgreSQL tables

For mapped values, composite keys, masking and separate missing, extra and changed counts, use [the optional content comparison](enterprise-controls.md#compare-mapped-content). It holds write-blocking locks on both sides.

For the default check, pause writes, let CDC catch up and stop the job. Use an account with read access to both sides. The command takes the managed job lock, then reads two independent repeatable-read snapshots. Concurrent writes can make results misleading.

```sh
defnex metadata reconcile --job orders --secrets secrets.env
```

The JSON report identifies the workspace version, tables, counts and comparison performed. A difference returns a nonzero exit code. Only explicit one-to-one ordinary tables without inheritance, row security or publication row filters are supported. The command checks the publication for pgoutput CDC. When both primary keys match the configured single unmasked integer key, it also compares sorted keys in groups of 2,048. Other supported tables get counts only. Matching counts or keys do not establish equality of other column values. No rows are repaired or printed. Each SQL statement has a 30-second timeout.
