# Web console and worker deployment

Use the console to edit mappings and inspect a job before starting a separate worker. The example below uses local files and a loopback listener. Configure [roles and authentication](permissions.md) before allowing other users to connect.

## 1. Build Release Binary
```bash
cargo build --release --locked --bin defnex
```

## 2. Launch the Web Control UI
```bash
./target/release/defnex ui --config defnex.toml --secrets secrets.env --bind 127.0.0.1:8080
```
Open `http://127.0.0.1:8080` to configure databases, table mappings, replication jobs, inspect `/metrics`, and export Kubernetes YAML manifests.

**Operating the console**

1. Add endpoints under **Connections** and define the source, target and mappings under **Pipelines**. Apply edits to the workspace, then validate and save them. The sample workspace must be saved before a first run.
2. Select a pipeline on the **Overview** map to isolate its route. Click its name for errors, mappings and the saved checkpoint. A stop request keeps the pipeline in `stopping` until the worker exits. Wait for shutdown before changing its configuration or resetting progress.
3. **Metrics** shows the latest run of each worker started by this UI process. The chart samples changes in applied-event counts while the tab is visible. Prometheus counters cover all runs since process startup. Separately deployed workers expose their own metrics endpoints.
4. Under **Deployment**, generate YAML explicitly. The output includes a Kubernetes Secret. Treat the exported file and clipboard as sensitive.

The UI is bundled into the Rust binary. No JavaScript build step or external asset service is required. Screenshots use synthetic data.

![DefneX console showing the pipeline map and worker status](ui-preview.png)

[Dark theme](ui-dark.png) · [Mobile layout](ui-mobile.png)

## 3. Run a Single Job (Headless / Worker Pod Mode)
```bash
./target/release/defnex run --workspace defnex.toml --job orders-sync --secrets secrets.env --metrics-bind 127.0.0.1:9090
```

## 4. Export Kubernetes Manifests
```bash
./target/release/defnex export-k8s --workspace defnex.toml --secrets secrets.env --namespace defnex > k8s-manifests.yaml
```

## 5. Deploy with Helm
```bash
helm install defnex ./charts/defnex --namespace defnex --create-namespace
```

Set `workspace.jobs[].enabled: false` to pause a worker. Helm keeps its checkpoint claim while the job remains in the list. The chart marks UI and worker checkpoint claims for retention. Deploy the retention annotation before removing jobs and back up checkpoints independently. The job's `target_options.auto_create_target: false` disables automatic target creation. For Kafka, set `hosts` and `kafka_topic` on the database and `source_options.partitions: [0, 1, 3]` on the job. Omitting partitions selects only partition zero. See the [pipeline editor](ui-partitions.png).

## Visual column mapping

1. Save the source and target connections. As an administrator, open a new or stopped pipeline and scroll to [Mappings](ui-mapping.png).
2. Choose a source schema and table. DefneX loads the columns and primary key, suggests a target with the same name and matches columns by name. Exact matches take precedence over unique case-insensitive matches.
3. Pick another target table or edit individual rows. Click a field to browse, type to filter or enter a new target name. Review the key checkboxes and choose a mask per target column. **Auto-map** fills missing rows and keeps manual target choices and masks.
4. For a relational target, enable **Only copy listed columns** to restrict the copy. Select **Apply changes**, then **Save changes**.

For [wide tables](ui-wide-mapping.png), select **Full screen** to keep the table names and controls above a scrolling list. Search matches source and target names. Filter by unmatched columns, type warnings, edits, masks or primary keys. Type warnings flag conversions between known type families. Check precision, length and database-specific conversions separately.

Use **Bulk mask** to select individual rows or **Select results** to include every filtered match, including rows outside the viewport. Review the count before applying a strategy. Changing the filter or search clears the selection. **Apply changes** validates the entire mapping and brings a conflicting row into view.

The console uses the saved account's metadata access for PostgreSQL, SQL Server and Oracle. MongoDB lists collections in the configured database and exposes `_id` and top-level fields declared in the collection's JSON schema. DefneX does not sample documents. Enter names manually for other connectors or when catalog access is unavailable.

## Schedules, schema review and transfer controls

See [operating pipelines](pipeline-operations.md) for timed starts, comparing the live catalog with a saved baseline, resumable initial copies, Kafka worker pools and rate limits. See [clean installation tests](clean-install.md) and [incremental checks and reviewed repairs](pipeline-operations.md#incremental-reconciliation). These features are opt-in. See [release security](release-security.md) for dependency scans, image inventories and verification of signed release artifacts.

## Worker alerts

The [monitoring guide](observability.md) covers replication lag, checkpoint age, local queue fill, retries, last successful write and throughput. Start the optional [OpenTelemetry, Prometheus, Grafana and Alertmanager stack](../deployment/observability/compose.yaml) for a continuous worker or enable `prometheus.alerts.sla.enabled` alongside worker alerts and `grafana.dashboards` for the two dashboard files in Kubernetes. The availability panel shows a rolling target, error budget and incident history. Webhook and SMTP delivery are opt-in.

For Prometheus Operator, enable both `prometheus.serviceMonitor.enabled` and `prometheus.alerts.enabled`. Both default to false. Set their respective `additionalLabels` to match your Prometheus selectors. Verify that worker samples have the expected `namespace` and `service` labels. The rules cover chart workers, excluding jobs started in the UI. When supplying `workspace.rawToml`, keep the chart job list and modes in sync with it.

- **DefnexWorkerUnavailable** fires when a continuous worker has no running pipeline for `unavailableFor` (default 5m). Check the pod, scrape discovery and job logs. A healthy idle worker stays clear. Jobs with `engine.snapshot_mode: initial_only` skip this alert.
- **DefnexBatchErrors** and **DefnexDeadLetterRecords** report counter increases over `window` (default 10m). Errors before the first successful scrape may be missed. Configure `engine.dlq.enabled` and `engine.dlq.path` on persistent storage to retain rejected records. Review them before replaying.

Route notifications in your existing Alertmanager. Installing the chart alone sends no messages.
