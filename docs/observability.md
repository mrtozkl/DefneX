# Replication monitoring and alerts

Use the [local Compose stack](../deployment/observability/compose.yaml) for a single continuous worker, or use the [Helm options](#kubernetes) with an existing monitoring installation. The two paths share the same Grafana dashboards. Nothing sends notifications outside the local stack by default.

The console's `/metrics` endpoint requires a valid session with unrestricted console read access. Use a private worker metrics listener for automatic scraping. Keep liveness and readiness checks on `/healthz` and `/readyz`.

## Read the Metrics screen

1. Open **Overview** and select a pipeline on the **Replication map**. Confirm the expected source, destination and status. Open **Metrics** in the sidebar.
2. Under **Worker activity**, search for the pipeline by name. Compare **Events**, **Batches** and **Last batch** before and after a known source commit. **Last batch** is a duration in milliseconds. The chart shows event throughput while the page is visible. An idle source can show zero.
3. If **Errors** or **DLQ** rises, select the pipeline name for its last error, mapping and checkpoint. On a managed installation, [find the same run in Worker logs](metadata-operations.md#operate-a-worker) before retrying.
4. To inspect the raw counters, choose **Refresh** under **Prometheus exposition**. The table shows the latest run per pipeline. Prometheus counters span runs since this process started. Separately deployed workers expose their own metrics endpoints.

![Worker activity for demo_orders with one applied event, one batch and no errors](ui-metrics.png)

In the [console walkthrough](console-quickstart.md#5-stop-change-an-order-and-resume), the second run applies a single update. The checkpoint includes the insert from the first run as well. For history across restarts, lag alerts and notifications, connect the monitoring stack below.

## Run the local stack

Start a continuous job using `defnex run --workspace defnex.toml --job orders-sync --secrets secrets.env --metrics-bind <private-ip>:9090`. Replace `<private-ip>` with a private interface reachable from Docker and choose the correct job ID. The Collector connects to `host.docker.internal:9090` by default. The unauthenticated worker endpoint should only be reachable from trusted collectors. Test connectivity to `/metrics` from the collector network, particularly on Linux where host loopback is separate from the bridge.

From the repository root in Bash, with Docker Compose v2 installed, set the worker address as a host and port without a scheme or path.

```bash
export DEFNEX_WORKER_TARGET=host.docker.internal:9090
read -rs -p "Initial Grafana admin password " DEFNEX_GRAFANA_PASSWORD
export DEFNEX_GRAFANA_PASSWORD
docker compose -f deployment/observability/compose.yaml up -d
```

| Service | Local URL | What to check |
| --- | --- | --- |
| Grafana | [Replication](http://127.0.0.1:13000/d/defnex-replication) and [Availability and incidents](http://127.0.0.1:13000/d/defnex-sla) | Sign in as `admin` with the initial password. Select the DefneX Prometheus data source, namespace `local` and service `defnex-worker`. |
| Prometheus | [Queries](http://127.0.0.1:19090) | Check `defnex_pipeline_up`, then `defnex:worker_available` after a rule evaluation. Rates need multiple samples. |
| Alertmanager | [Active alerts and silences](http://127.0.0.1:19093) | Check labels, active alerts and expiry times before changing notification routes. |

Published ports bind to host loopback. The Prometheus OTLP receiver and Alertmanager API are writable and have no login in this stack. Keep the Docker network private. Restrict access to the Docker daemon, the password environment and all three volumes. The Grafana password initializes a new volume. Change an existing password in Grafana.

Run `docker compose -f deployment/observability/compose.yaml down` with the same environment to stop the services. Named volumes retain Grafana data, silences and 35 days of Prometheus samples. Use a separate Compose project per worker to keep local service identities and history separate. Set `DEFNEX_GRAFANA_PORT`, `DEFNEX_PROMETHEUS_PORT` and `DEFNEX_ALERTMANAGER_PORT` to avoid host port conflicts.

## Metrics and OpenTelemetry

The [Collector configuration](../deployment/observability/collector.yml) uses the [Prometheus receiver](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/receiver/prometheusreceiver) to scrape the worker every 10 seconds and retain DefneX metrics. The [metrics pipeline](https://opentelemetry.io/docs/collector/configuration/) limits memory, batches samples and sends OTLP/HTTP to the [Prometheus OTLP endpoint](https://prometheus.io/docs/guides/opentelemetry/) at `http://prometheus:9090/api/v1/otlp`. The exporter adds `/v1/metrics`. The integration covers metrics only. For an existing Collector, merge the receiver, processors, exporter and service pipeline into its configuration. Provide `DEFNEX_WORKER_TARGET` and `DEFNEX_OTLP_ENDPOINT`, configure authenticated TLS for remote exporters and preserve the `namespace` and `service` labels. Avoid ingesting a second copy of the same worker.

The worker exposes Prometheus text on `/metrics`. Its labels are `pipeline_id`, `source` and `target`. Scope queries by namespace and service if more than one installation has the same pipeline IDs.

| Metric | Meaning |
| --- | --- |
| `defnex_replication_lag_seconds` | At the last successful write, elapsed time from the oldest positive event timestamp in that delivery. Absent until a usable timestamp exists. A future-only or undated delivery clears the gauge. Clock skew affects this measure. Kafka and S3 stamp events at read time, so upstream waiting time is excluded. |
| `defnex_checkpoint_timestamp_seconds` and `defnex_checkpoint_age_seconds` | Unix time and current age of the durable checkpoint loaded at startup or saved before source acknowledgement. Absent until one exists. An idle source can have an old checkpoint. |
| `defnex_queue_depth`, `defnex_queue_capacity` and `defnex_queue_fill_ratio` | Local bounded channel occupancy in events or transactions according to the reader. Sampled at stream startup, around writes and every 250 ms during a pending write. Does not cover the source database or broker backlog. |
| `defnex_applied_bytes_total` | Estimated event bytes for successful target writes. Excludes failed attempts, dead letters and PostgreSQL receipt replays. Estimates can differ from wire bytes and target storage. |
| `defnex_retries_total` | Additional apply attempts that actually started. The first attempt is excluded. |
| `defnex_last_write_timestamp_seconds` | Unix time of the latest successful target write in the current run, absent before the first write. |
| `defnex_write_in_progress_seconds` | Elapsed time in the current apply, including retry backoff. Zero while idle. |

Calculate throughput with counter rates. For example, use `sum by (namespace, service, pipeline_id) (rate(defnex_events_applied_total[5m]))` for events per second and `sum by (namespace, service, pipeline_id) (rate(defnex_applied_bytes_total[5m]))` for estimated bytes per second. The event counter includes successful batch outcomes and acknowledged receipt replays. During an initial copy it can advance ahead of the final checkpoint. The byte counter measures writes. A write followed by a failed checkpoint can advance only the byte counter.

## Availability and incidents

[Local rules](../deployment/observability/rules.yml) run once a minute. The dashboard shows observed worker availability. This measures whether a continuous pipeline is running, independently of delivery lag and data correctness.

- `defnex:worker_available` is 1 if at least one pipeline for the service reports up with a sample less than 60 seconds old. Missing or stopped workers count as 0. A collector outage can therefore lower availability. Time when Prometheus itself did not evaluate rules is absent from the denominator.
- `defnex:availability_ratio` averages these observations over the most recent 30 days, including partial windows on a new installation. `defnex:sla_target_ratio` defaults to 99.9%. The remaining error budget is `(availability - target) / (1 - target)`. A negative result means the budget is exhausted. A 100% target has no budget.
- `DefnexAvailabilityBelowSLA` requires at least 30 evaluation samples. `DefnexWorkerUnavailable` reports outages separately. `DefnexReplicationLagHigh` requires a lag above 30 seconds with a write in the last 60 seconds. This prevents a single slow write on an idle source from triggering repeatedly.
- `DefnexQueueSaturated` requires at least 90% fill. `DefnexWriteStalled` requires an in-flight write over 60 seconds. All five conditions must persist for another five minutes to fire. Batch errors and new DLQ records use counter increases over ten minutes.
- Review pending and firing intervals in **Availability and incidents**. The timeline uses Prometheus [ALERTS series](https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/) within sample retention. It includes silenced events. It does not record delivery receipts or who changed a silence.

### Notifications and silences

Use [Alertmanager](https://prometheus.io/docs/alerting/latest/alertmanager/) to create a time-limited silence. Match `namespace`, `service` and `alertname`, include an owner and reason, then verify the affected alerts. Expire it after maintenance. Rule evaluation and the history panel continue while notifications are muted.

The [default receiver](../deployment/observability/alertmanager.yml) has no destination. To opt in, set `DEFNEX_ALERT_CONFIG` to the absolute path of one of the following [Alertmanager configurations](https://prometheus.io/docs/alerting/latest/configuration/). Set `DEFNEX_ALERT_SECRETS` to an absolute directory containing only the corresponding secret file. Grant read access to the Alertmanager container user. Keep live credentials outside the repository.

| Channel | Configuration | Secret file |
| --- | --- | --- |
| Webhook | [Webhook example](../deployment/observability/alertmanager-webhook.yml) with redirects disabled | `webhook-url` containing a trusted HTTPS receiver URL for Alertmanager payloads |
| Email | Copy the [SMTP example](../deployment/observability/alertmanager-email.yml) and replace the server, user, sender and recipient. TLS is required. | `smtp-password` containing the SMTP password |

Run `docker compose -f deployment/observability/compose.yaml up -d --force-recreate alertmanager` after configuration changes. Both examples group by namespace, service and alert name, wait 30 seconds, repeat every four hours and send resolution updates. Test with a controlled destination before enabling production delivery.

## Kubernetes

Merge these settings into the DefneX Helm values for a cluster with Prometheus Operator and Grafana.

```yaml
prometheus:
  serviceMonitor:
    enabled: true
    interval: 15s
  alerts:
    enabled: true
    unavailableFor: 5m
    sla:
      enabled: true
      window: 30d
      targetRatio: 0.999
      freshSeconds: 60
      lagSeconds: 30
      queueFillRatio: 0.9
      writeSeconds: 60
grafana:
  dashboards: true
```

Match Operator selectors with the chart's `additionalLabels`. Keep the scrape interval below `freshSeconds`, provide retention covering the full window and check the rule evaluation interval. The chart creates per-service SLA rules for enabled continuous jobs only. Paused and `initial_only` jobs have no availability target. The chart does not install the monitoring services. Route these rules through your cluster Alertmanager.

Use a Grafana sidecar watching the dashboard ConfigMap label `grafana_dashboard: "1"` or customize `grafana.dashboardLabels`. Alternatively, import the [two JSON files](../charts/defnex/files/dashboards/) via [Grafana provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/). Select a Prometheus data source with the worker metrics and recording rules.

## Isolated check

Run `DEFNEX_TEST_MONITORING=1 python3 -B scripts/check-observability.py` with Docker Compose. The script uses a unique project, temporary volumes, dynamic loopback ports, synthetic worker data and an internal webhook. It shortens rule intervals, queries both provisioned dashboards, verifies firing and recovery, checks history, tests a silence and removes its test project. It never needs production credentials.
