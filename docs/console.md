# Web console guide

For a first run, follow the [PostgreSQL walkthrough with screenshots](console-quickstart.md). If you already have a pipeline, start in **Overview**. Select its name under **Replication map** to isolate the route, then select the name in the table to see its status, last error, mappings and checkpoint.

![DefneX console showing the replication map and pipeline status](ui-preview.png)

[Dark theme](ui-dark.png) · [Mobile layout](ui-mobile.png) · [Operator view](ui-operator.png)

## Find a screen

| Task | Where to go |
| --- | --- |
| Add a database, broker or bucket | **Connections → New connection**. Choose the [engine and connection fields](connectors.md#add-a-connection-in-the-console). |
| Map a table or hide a column | **Pipelines → Edit pipeline → Mappings**. Review [keys and masks](#visual-column-mapping). |
| Copy existing rows before streaming | **Pipelines → Edit pipeline → Replication settings → Start mode**. Check [initial copy prerequisites](recovery.md#initial-copy-and-recovery). |
| Produce test data | **Connections → Synthetic data**. Start with a [read-only preview](synthetic-data.md#preview-rows-in-the-console). |
| See whether writes are succeeding | **Metrics → Worker activity**. Check [events, errors and dead letters](observability.md#read-the-metrics-screen). |
| Review a user's actions | **Audit log**. [Filter by outcome and action](permissions.md#operation-audit). |
| Generate Kubernetes YAML | **Deployment → Generate YAML**. [Protect the exported credentials](#export-kubernetes-manifests). |

The sidebar follows your [role, permissions and scope](permissions.md). A viewer can inspect a pipeline, an operator can also start or stop it, and an administrator can change the workspace. On a narrow screen open **Navigation** in the header. Some pages require [management PostgreSQL](#manage-a-shared-workspace).

## Edit and save a workspace

1. Stop affected pipelines before editing a shared connection. Under **Connections**, check **Used by**. Select a connection name or **Edit connection**. Existing credentials are masked. Leave them unchanged to keep them.
2. Choose **Apply changes** to update the browser draft. Repeat for related edits. The **Unsaved changes** banner stays visible until the workspace is saved.
3. Choose **Validate** in the header. Check the connection and pipeline counts. Correct configuration errors, then choose **Save changes**. This saves the whole workspace. Save connections before browsing their tables.
4. In **Pipelines**, use the pencil to edit settings. Clicking the name opens inspection. Apply, validate and save again after edits. A successful save enables starting and exporting. Verify database access with a controlled run.

## Visual column mapping

1. Save the source and target connections. Choose **Pipelines → New pipeline** or use **Edit pipeline** on a stopped job. Select **Source** and **Target**, then scroll to **Mappings**.
2. Choose a source schema and table. DefneX loads the columns and primary key, suggests a target with the same name and matches columns by name. Exact matches take precedence over unique case-insensitive matches.
3. Pick another target table or edit individual rows. Click a field to browse, type to filter or enter a new target name. Review the key checkboxes and choose a mask per target column. **Auto-map** fills missing rows and keeps manual target choices and masks.
4. For a relational target, enable **Only copy listed columns** to restrict the copy. Select **Apply changes → Validate → Save changes**. Verify one test row at the target, including the masked fields.

![Column editor with source and target fields, key selections and per-column masks](ui-mapping.png)

For [wide tables](ui-wide-mapping.png), select **Full screen** to keep the table names and controls above a scrolling list. Search matches source and target names. Filter by unmatched columns, type warnings, edits, masks or primary keys. Type warnings flag conversions between known type families. Check precision, length and database-specific conversions separately.

Use **Bulk mask** to select individual rows or **Select results** to include every filtered match, including rows outside the viewport. Review the count, select a strategy and choose **Apply mask**. Changing the filter or search clears the selection. **Apply changes** validates the entire mapping and brings a conflicting row into view.

The console uses the saved account's metadata access for PostgreSQL, SQL Server and Oracle. MongoDB lists collections in the configured database and exposes `_id` and top-level fields declared in the collection's JSON schema. DefneX does not sample documents. Enter names manually for other connectors or when catalog access is unavailable.

## Run and inspect a pipeline

1. In **Pipelines**, find the job by name. Choose **Start pipeline** (triangle) and wait for **Running**. If the button is disabled, [check the workspace and worker owner](troubleshooting.md#the-console-will-not-start-a-pipeline).
2. Commit a test change at the source. In **Metrics**, look for an increase in **Events** and **Batches**. Verify the mapped row at the destination. Return to **Pipelines** and select **Inspect pipeline and checkpoint** (clock) for the saved position.
3. To pause a local run, use **Stop pipeline** (square), confirm **Stop** and wait for **Stopped**. Start the same pipeline to resume. Closing the browser tab leaves the server running.

> **Reset checkpoint** deletes the saved position. Restarting can replay or skip data. Follow [restart and recovery](recovery.md) before considering a reset.

## Manage a shared workspace

With a [managed console](management.md), open the following pages from the sidebar. Your administrator configures the management database, storage credentials and any backup agent on the server.

| Task | Screen and next step |
| --- | --- |
| Undo a configuration change | **Versions → Restore** creates a [new version](metadata-operations.md#save-or-restore-a-revision) and preserves checkpoints. |
| Run once or on an interval | **Schedules → Save schedule**. Check the [next start and last attempt](pipeline-operations.md#scheduled-starts). |
| Review a table definition | **Schema changes → Compare**. Inspect the columns before [saving a baseline](pipeline-operations.md#schema-changes). |
| Investigate an independent worker | **Workers → pipeline name** opens [Run history](metadata-operations.md#operate-a-worker). Match the run number in **Worker logs**. |
| Archive logs in PostgreSQL | **Log retention → Preview** shows [eligible records](metadata-operations.md#configure-log-retention). |
| Export archived logs | **Log retention → External archive** shows [S3 or MinIO verification](metadata-operations.md#copy-archives-to-s3-or-minio). |
| Check a recovery point | **Backups → Verify** starts a [verification job](metadata-backup.md#backups-in-the-console) on the backup agent. |

## Export Kubernetes manifests

1. Check **Enable for automatic start** on each pipeline you intend to include. Save your edits before exporting. Avoid starting another worker for an active pipeline.
2. Open **Deployment** and choose **Generate YAML**. Review the saved, enabled pipelines under **Kubernetes YAML**.
3. Use **Copy** only in an approved environment. The output contains a Kubernetes Secret. Protect the clipboard and destination file. Generating the YAML leaves deployment to your cluster tooling.

## Start the console

If your team already runs a console, use its URL and [sign in](permissions.md). For a local test, the Rust binary includes the UI. From the repository root, [build DefneX](quickstart.md#build-defnex) and launch it on loopback. Use a fresh, private working directory for the sample workspace.

```bash
cargo build --release --locked --bin defnex
binary="$PWD/target/release/defnex"
cd "$(mktemp -d)"
read -rsp 'Console password: ' DEFNEX_UI_PASSWORD && printf '\n'
export DEFNEX_UI_PASSWORD DEFNEX_UI_USER=admin
export DEFNEX_UI_ROLES='{"local:admin":"admin"}'
"$binary" ui --auth-enabled --config defnex.toml --secrets secrets.env --bind 127.0.0.1:8080
```

Open [127.0.0.1:8080](http://127.0.0.1:8080) and select **Local account**. Enter **admin** and the password from the prompt. Follow the [web console quickstart](console-quickstart.md). Keep the process running during the exercise. Protect the workspace, secrets and checkpoints. Close the shell or unset `DEFNEX_UI_PASSWORD` after stopping the server. Configure [network restrictions and HTTPS](console-security.md) before sharing the console.

## Separate workers and Helm

For a headless worker, stop the UI run first and use the saved workspace directory. Replace the example ID with your job ID. The [CLI reference](cli.md) also covers workspace and pipeline commands.

```bash
defnex run --workspace defnex.toml --job orders-sync --secrets secrets.env --metrics-bind 127.0.0.1:9090
```

For automation, export manifests with `defnex export-k8s --workspace defnex.toml --secrets secrets.env --namespace defnex > k8s-manifests.yaml`. For a chart installation, review [deployment settings](metadata-deployment.md) before running `helm install defnex ./charts/defnex --namespace defnex --create-namespace` from the repository root.

Set `workspace.jobs[].enabled: false` to pause a worker. Helm keeps its checkpoint claim while the job remains in the list. The chart marks UI and worker checkpoint claims for retention. Deploy the retention annotation before removing jobs and back up checkpoints independently. The job's `target_options.auto_create_target: false` disables automatic target creation. For Kafka, set `hosts` and `kafka_topic` on the database and `source_options.partitions: [0, 1, 3]` on the job. Omitting partitions selects only partition zero. See the [pipeline editor](ui-partitions.png).

## Worker alerts

The [monitoring guide](observability.md) covers replication lag, checkpoint age, local queue fill, retries, last successful write and throughput. Start the optional [OpenTelemetry, Prometheus, Grafana and Alertmanager stack](../deployment/observability/compose.yaml) for a continuous worker or enable `prometheus.alerts.sla.enabled` alongside worker alerts and `grafana.dashboards` for the two dashboard files in Kubernetes. The availability panel shows a rolling target, error budget and incident history. Webhook and SMTP delivery are opt-in.

For Prometheus Operator, enable both `prometheus.serviceMonitor.enabled` and `prometheus.alerts.enabled`. Both default to false. Set their respective `additionalLabels` to match your Prometheus selectors. Verify that worker samples have the expected `namespace` and `service` labels. The rules cover chart workers, excluding jobs started in the UI. When supplying `workspace.rawToml`, keep the chart job list and modes in sync with it.

- **DefnexWorkerUnavailable** fires when a continuous worker has no running pipeline for `unavailableFor` (default 5m). Check the pod, scrape discovery and job logs. A healthy idle worker stays clear. Jobs with `engine.snapshot_mode: initial_only` skip this alert.
- **DefnexBatchErrors** and **DefnexDeadLetterRecords** report counter increases over `window` (default 10m). Errors before the first successful scrape may be missed. Configure `engine.dlq.enabled` and `engine.dlq.path` on persistent storage to retain rejected records. Review them before replaying.

Route notifications in your existing Alertmanager. Installing the chart alone sends no messages.
