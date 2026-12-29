"""Render the chart, check worker settings and extract the rules for promtool."""
from pathlib import Path
import subprocess
import textwrap
import tomllib


def render(*values):
    args = ["helm", "template", "defnex", "charts/defnex"]
    for value in values:
        args.extend(["--set", value])
    return subprocess.check_output(args, encoding="utf-8")


def config(manifests):
    block = manifests.split("defnex.toml: |\n", 1)[1].split("\n---", 1)[0]
    return tomllib.loads(textwrap.dedent(block))


alerts = "prometheus.alerts.enabled=true"
sla = "prometheus.alerts.sla.enabled=true"
installed = render()
version = tomllib.loads(Path("Cargo.toml").read_text(encoding="utf-8"))["workspace"]["package"]["version"]
chart = Path("charts/defnex/Chart.yaml").read_text(encoding="utf-8").splitlines()
assert f"version: {version}" in chart and f'appVersion: "{version}"' in chart
assert f'image: "defnex:{version}"' in installed
assert "kind: NetworkPolicy" in installed and "ingress: []" in installed
assert "kind: NetworkPolicy" not in render("controlPlane.enabled=false")
clients = "controlPlane.networkPolicy.allowedClients[0]"
exposed = render("ingress.enabled=true", clients+".namespace=gateway", clients+".podLabels.app=proxy",
                 "controlPlane.service.port=8088", "workspace.secretKeys[0]=UI_DATABASE_PASSWORD")
policy = exposed.split("kind: NetworkPolicy", 1)[1].split("---", 1)[0]
assert "component: control-plane" in policy and "port: 8080" in policy
assert 'kubernetes.io/metadata.name: "gateway"' in policy and 'app: proxy' in policy
assert policy.count("- namespaceSelector:") == 1 and "\n          podSelector:" in policy
assert "envFrom:" not in exposed
for doc in exposed.split("\n---"):
    if "kind: Deployment" in doc:
        assert ("UI_DATABASE_PASSWORD" in doc) == ("name: defnex-ui\n" in doc)
        assert "DEFNEX_DB_ORACLE_PROD_PASSWORD" in doc

guarded = config(render("workspace.jobs[0].job_id=guarded", "workspace.jobs[0].source_db_id=pg-source",
                        "workspace.jobs[0].target_db_id=analytics", "workspace.jobs[0].checkpoint_path=guard.json",
                        "workspace.jobs[0].engine.delivery_guard=true", "workspace.jobs[0].engine.catalog_guard=true",
                        "workspace.jobs[0].target_options.auto_create_target=false"))
assert guarded["jobs"][0]["engine"]["delivery_guard"]
assert guarded["jobs"][0]["engine"]["catalog_guard"]
assert not guarded["jobs"][0]["target_options"]["auto_create_target"]
native = config(render("workspace.jobs[0].job_id=receipts", "workspace.jobs[0].source_db_id=pg-source",
                       "workspace.jobs[0].target_db_id=mongo", "workspace.jobs[0].checkpoint_path=rc.json",
                       "workspace.jobs[0].engine.target_receipts=true", "workspace.jobs[0].engine.target_fencing=true",
                       "workspace.jobs[0].engine.batch_size=1", "workspace.jobs[0].target_options.auto_create_target=false"))
assert native["jobs"][0]["engine"]["target_receipts"] and native["jobs"][0]["engine"]["target_fencing"]
atomic = render("workspace.jobs[0].job_id=atomic", "workspace.jobs[0].source_db_id=pg-source",
                "workspace.jobs[0].target_db_id=pg-analytics", "workspace.jobs[0].checkpoint_path=atomic.json",
                "workspace.jobs[0].engine.preserve_transactions=true",
                "workspace.jobs[0].engine.snapshot_mode=initial_and_cdc", "snapshotKeySecret=copy-key",
                "workspace.jobs[0].engine.snapshot_chunk_rows=1000", "workspace.jobs[0].engine.snapshot_parallelism=3",
                "workspace.jobs[0].engine.snapshot_max_bytes=8589934592",
                "workspace.jobs[0].engine.max_events_per_second=250",
                "workspace.jobs[0].engine.target_fencing=true",
                "workspace.jobs[0].engine.transaction_spool_bytes=16777216",
                "workspace.jobs[0].engine.transaction_receipts=true", "dlqKeySecret=protected-queue")
assert config(atomic)["jobs"][0]["engine"]["transaction_spool_bytes"] == 16777216
assert atomic.count("name: DEFNEX_SNAPSHOT_KEY") == 2 and "DEFNEX_SNAPSHOT_KEY" not in installed
copy_engine = config(atomic)["jobs"][0]["engine"]
assert copy_engine["snapshot_chunk_rows"] == 1000 and copy_engine["snapshot_parallelism"] == 3
assert copy_engine["snapshot_max_bytes"] == 8589934592 and copy_engine["max_events_per_second"] == 250
assert config(atomic)["jobs"][0]["engine"]["transaction_receipts"]
assert config(atomic)["jobs"][0]["engine"]["target_fencing"]
oidc = render("controlPlane.auth.enabled=true", "controlPlane.auth.oidcSecret=console-oidc",
              "controlPlane.auth.oidcCaSecret=identity-trust")
assert oidc.count('name: DEFNEX_OIDC_CA_FILE') == 1 and oidc.count('secretName: "identity-trust"') == 1
assert not any("identity-trust" in d and "component: worker" in d for d in oidc.split("\n---"))
assert oidc.count("name: DEFNEX_OIDC_CLIENT_SECRET") == 1
assert oidc.count('name: "console-oidc"') == 5 and "DEFNEX_OIDC_" not in installed
assert atomic.count("name: DEFNEX_DLQ_KEY") == 2 and "DEFNEX_DLQ_KEY" not in installed
assert config(atomic)["jobs"][0]["engine"]["preserve_transactions"]
assert 'key: "password"' in render("metadataPostgres.mode=external", "metadataPostgres.external.host=cluster-rw",
                                   "metadataPostgres.external.passwordKey=password",
                                   "metadataPostgres.existingSecret=cluster-app", "controlPlane.enabled=false")
assert "kind: PrometheusRule" not in installed
assert installed.count('name: "defnex-ui-login"') == 2 and 'key: DEFNEX_UI_ROLES' in installed
isolated = render("workspace.jobs[0].job_id=first", "workspace.jobs[0].source_db_id=oracle-prod",
                  "workspace.jobs[0].target_db_id=pg-analytics","workspace.jobs[0].checkpoint_path=first.json",
                  "workspace.jobs[1].job_id=second", "workspace.jobs[1].source_db_id=other",
                  "workspace.jobs[1].target_db_id=pg-analytics","workspace.jobs[1].checkpoint_path=second.json",
                  "workspace.databases.other.engine=postgres","workspace.databases.other.password=${OTHER_PASSWORD}",
                  "workspace.jobs[0].dlqKeySecret=only-first")
for job, own, excluded in [("first", "DEFNEX_DB_ORACLE_PROD_PASSWORD", "OTHER_PASSWORD"),
                           ("second","OTHER_PASSWORD","DEFNEX_DB_ORACLE_PROD_PASSWORD")]:
    pod = next(doc for doc in isolated.split("---") if "kind: Deployment" in doc and f"name: defnex-job-{job}\n" in doc)
    assert "envFrom:" not in pod and "automountServiceAccountToken: false" in pod
    assert own in pod and excluded not in pod and "DEFNEX_DB_PG_ANALYTICS_PASSWORD" in pod
    assert ("only-first" in pod) == (job == "first")
assert "DEFNEX_METADATA_" not in installed
assert "DEFNEX_ARCHIVE_S3_" not in installed
assert "defnex-metadata-pg" not in installed

secret = "metadataPostgres.existingSecret=metadata-credentials"
auth = ("controlPlane.auth.enabled=true", "controlPlane.auth.passwordSecret=console-password")
bundled = render("metadataPostgres.mode=bundled", secret, *auth)
assert "kind: NetworkPolicy" in bundled
assert "claimName: defnex-metadata-pg" in bundled
assert "CREATE ROLE defnex LOGIN" in bundled
assert bundled.count("key: postgres-password") == 1
assert bundled.count("key: app-password") == 3
assert bundled.count('value: "defnex-metadata-pg"') == 2
assert "DEFNEX_METADATA_CA_FILE" not in bundled
assert "DEFNEX_ARCHIVE_S3_" not in bundled
assert "DEFNEX_SIEM_" not in bundled
external = render(
    "metadataPostgres.mode=external",
    secret,
    *auth,
    "metadataPostgres.external.host=pg.internal",
    "metadataPostgres.external.caSecret=metadata-tls",
    "controlPlane.auth.ldapGroupPermissions.test={viewer}",
)
assert "defnex-metadata-pg" not in external
assert "postgres-password" not in external
assert external.count("key: app-password") == 2
assert external.count('value: "pg.internal"') == 2
assert external.count("DEFNEX_METADATA_CA_FILE") == 2
assert external.count('secretName: "metadata-tls"') == 2
assert "DEFNEX_LDAP_GROUP_PERMISSIONS" in external
for manifests, tls in ((bundled, "false"), (external, "true")):
    assert config(manifests) == config(installed)
    for name in ("defnex-ui", "defnex-job-orders-sync"):
        app = next(doc for doc in manifests.split("\n---") if "kind: Deployment" in doc and f"name: {name}\n" in doc)
        assert "postgres-password" not in app
        assert ('name: "console-password"' in app) == (name == "defnex-ui")
        assert "key: app-password" in app
        assert f'DEFNEX_METADATA_TLS\n              value: "{tls}"' in app
assert 'key: app-password' in render("metadataPostgres.mode=bundled", secret, "controlPlane.enabled=false")

archive = "archiveS3.existingSecret=archive-credentials"
archive_ca = "archiveS3.caSecret=archive-tls"
managed = ["metadataPostgres.mode=bundled", secret, *auth]
siem = ["siem.existingSecret=audit-target", "siem.token=true", "siem.privateCA=true"]
siem_chart = render(*managed, *siem)
assert "values: [control-plane, worker, siem]" in siem_chart
assert siem_chart.count("name: DEFNEX_SIEM_HMAC_KEY_FILE") == 1
for doc in siem_chart.split("\n---"):
    if "name: defnex-siem\n" in doc and "kind: Deployment" in doc:
        assert 'args: ["metadata", "siem", "serve"]' in doc
        assert "DEFNEX_SIEM_TOKEN_FILE" in doc and "DEFNEX_SIEM_CA_FILE" in doc
        assert "envFrom:" not in doc and "DEFNEX_UI_PASSWORD" not in doc
    else:
        assert "audit-target" not in doc and "DEFNEX_SIEM_" not in doc
remote = render("metadataPostgres.mode=external", "metadataPostgres.external.host=pg.internal",
                "metadataPostgres.external.caSecret=metadata-tls", "controlPlane.enabled=false", secret, *siem)
sender = next(doc for doc in remote.split("\n---") if "name: defnex-siem\n" in doc)
assert "DEFNEX_METADATA_CA_FILE" in sender and 'secretName: "metadata-tls"' in sender
assert "DEFNEX_ARCHIVE_S3_CA_FILE" not in render(*managed, archive)
with_archive = render("metadataPostgres.mode=external", "metadataPostgres.external.host=pg.internal",
                      "metadataPostgres.external.caSecret=metadata-tls", secret, *auth, archive, archive_ca)
for doc in with_archive.split("\n---"):
    if "kind: Deployment" not in doc or "name: defnex-ui\n" not in doc:
        assert "DEFNEX_ARCHIVE_S3_" not in doc and "archive-credentials" not in doc and "archive-tls" not in doc
        continue
    assert 'secretName: "archive-tls"' in doc and 'secretName: "metadata-tls"' in doc
    assert "value: /etc/defnex/archive/ca.crt" in doc
    assert "DEFNEX_ARCHIVE_S3_ALLOW_HTTP" not in doc
    mandatory = ("BUCKET", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY")
    for key in (*mandatory, "SESSION_TOKEN", "REGION", "PREFIX", "ENDPOINT", "PATH_STYLE"):
        name = f"DEFNEX_ARCHIVE_S3_{key}"
        entry = doc.split(f"- name: {name}\n", 1)[1].split("- name:", 1)[0]
        assert 'secretKeyRef:' in entry and 'name: "archive-credentials"' in entry
        assert f"key: {name}\n" in entry and f"optional: {str(key not in mandatory).lower()}" in entry
assert with_archive.count("name: DEFNEX_ARCHIVE_S3_BUCKET\n") == 1
assert "kind: CronJob" not in bundled and "DEFNEX_BACKUP_S3_" not in installed
backups = ["metadataBackup.enabled=true", "metadataBackup.image=backup:ci",
           "metadataBackup.existingSecret=backup-credentials", "metadataBackup.caSecret=backup-tls"]
jobs = render(*managed, *backups, archive)
assert "values: [control-plane, worker, backup]" in jobs
for doc in jobs.split("\n---"):
    if "kind: CronJob" not in doc:
        assert "DEFNEX_BACKUP_S3_" not in doc and "backup-credentials" not in doc
        continue
    assert 'args: ["metadata", "backup", "run"]' in doc and "concurrencyPolicy: Forbid" in doc
    assert 'image: "backup:ci"' in doc and 'secretName: "backup-tls"' in doc
    assert "DEFNEX_BACKUP_S3_BUCKET" in doc and "DEFNEX_BACKUP_S3_SECRET_ACCESS_KEY" in doc
    assert "DEFNEX_BACKUP_S3_ALLOW_HTTP" not in doc and "DEFNEX_ARCHIVE_S3_" not in doc
    assert "key: app-password" in doc and "postgres-password" not in doc
    assert "envFrom:" not in doc and "readOnlyRootFilesystem: true" in doc
assert jobs.count("kind: CronJob") == 1
agent = [*managed, *backups, "metadataBackup.agent.enabled=true"]
interactive = render(*agent, "metadataBackup.agent.recoverySecret=dr-credentials",
                     "metadataBackup.agent.caSecret=dr-tls")
assert interactive.count('args: ["metadata", "backup", "serve"]') == 1
for doc in interactive.split("\n---"):
    if "defnex.io/backup-role: agent" in doc:
        assert "kind: Deployment" in doc and "type: Recreate" in doc
        assert "DEFNEX_RECOVERY_PASSWORD" in doc and "DEFNEX_RECOVERY_CA_FILE" in doc
        assert "DEFNEX_BACKUP_S3_BUCKET" in doc and "restartPolicy: Always" in doc
    else:
        assert "DEFNEX_RECOVERY_" not in doc and "dr-credentials" not in doc and "dr-tls" not in doc
assert "DEFNEX_RECOVERY_" not in render(*agent)
external_backup = render("metadataPostgres.mode=external", "metadataPostgres.external.host=pg.internal",
                         "metadataPostgres.external.caSecret=metadata-tls", secret, "controlPlane.enabled=false", *backups)
cron = next(doc for doc in external_backup.split("\n---") if "kind: CronJob" in doc)
assert 'secretName: "metadata-tls"' in cron and "DEFNEX_METADATA_CA_FILE" in cron
secured = render(*managed, "pgPasswordRefreshSeconds=45", "controlPlane.auth.scopesSecret=console-scopes",
                 "controlPlane.auth.sessionSecret=web-key", "controlPlane.auth.allowedNetworks={10.0.0.0/8}",
                 "controlPlane.credentialSecret=ui-bindings", "workspace.jobs[0].job_id=protected",
                 "workspace.jobs[0].credentialSecret=job-bindings", "workspace.jobs[0].source_db_id=a",
                 "workspace.jobs[0].target_db_id=b", "workspace.jobs[0].checkpoint_path=protected.json")
assert secured.count("name: DEFNEX_SECRET_BINDINGS") == 2
assert secured.count('name: DEFNEX_PG_PASSWORD_REFRESH_SECONDS\n              value: "45"') == 2
for doc in secured.split("\n---"):
    if "kind: Deployment" not in doc:
        continue
    ui = "name: defnex-ui\n" in doc
    worker = "name: defnex-job-protected\n" in doc
    assert ("DEFNEX_UI_SCOPES" in doc and "console-scopes" in doc) == ui
    assert ("DEFNEX_SESSION_SECRET" in doc and "web-key" in doc) == ui
    assert ("DEFNEX_UI_ALLOWED_NETWORKS" in doc and "10.0.0.0/8" in doc) == ui
    assert ("ui-bindings" in doc) == ui and ("job-bindings" in doc) == worker
    assert ("mountPath: /etc/defnex/providers" in doc) == (ui or worker)
for values, reason in [
    (["controlPlane.auth.oidcCaSecret=trust"], "oidcCaSecret requires oidcSecret"),
    (["ingress.enabled=true"], "networkPolicy.allowedClients"),
    ([clients+".namespace=gateway"], "nonempty podLabels"),
    ([clients+".podLabels.app=gateway"], "requires a namespace"),
    (["workspace.secretKeys[0]=DEFNEX_UI_ROLES"], "Only connection credentials"),
    (["workspace.databases.oracle-prod.password=plaintext"], "whole-field credential reference"),
    (["workspace.databases.oracle-prod.connection_string=inline"], "whole-field credential reference"),

    ([sla], "SLA rules require prometheus.alerts.enabled"),
    ([alerts, sla, "prometheus.alerts.sla.targetRatio=1.01"], "SLA ratios must be"),
    ([alerts, sla, "prometheus.alerts.sla.queueFillRatio=0"], "SLA ratios must be"),
    ([alerts, sla, "prometheus.alerts.sla.window=0d"], "SLA window must be"),
    ([alerts, sla, "prometheus.alerts.sla.freshSeconds=-3"], "SLA durations require"),
    ([alerts, sla, "prometheus.alerts.sla.lagSeconds=1.5"], "SLA durations require"),
    (["controlPlane.auth.enabled=false","controlPlane.auth.scopesSecret=operators"], "scopesSecret requires authentication"),
    (["controlPlane.credentialSecret=vault"], "credentialSecret requires managed"),
    (siem, "siem.existingSecret requires managed"),
    ([*managed, "siem.existingSecret=metadata-credentials"], "dedicated siem.existingSecret"),
    ([*managed, "secrets.DEFNEX_SIEM_URL=misplaced"], "Keep SIEM keys"),
    ([*managed, *siem, "controlPlane.credentialSecret=audit-target"], "dedicated siem.existingSecret"),
    (["pgPasswordRefreshSeconds=45"], "pgPasswordRefreshSeconds requires managed"),
    ([*managed, "pgPasswordRefreshSeconds=86401"], "pgPasswordRefreshSeconds must be"),
    ([*managed, "pgPasswordRefreshSeconds=-1"], "pgPasswordRefreshSeconds must be"),
    ([*managed, "controlPlane.credentialSecret=metadata-credentials"], "dedicated credentialSecret"),
    ([*managed, "secrets.DEFNEX_UI_PASSWORD=misplaced"], "outside workspace secrets"),
    ([*managed, "secrets.DEFNEX_UI_ROLES=misplaced"], "outside workspace secrets"),
    ([*managed, "secrets.DEFNEX_LDAP_URL=misplaced"], "outside workspace secrets"),
    ([*managed, "secrets.DEFNEX_SESSION_SECRET=misplaced"], "outside workspace secrets"),
    (backups, "metadataPostgres.mode"),
    ([*agent, "metadataBackup.agent.recoverySecret=metadata-credentials"], "dedicated metadataBackup.agent.recoverySecret"),
    (["secrets.DEFNEX_RECOVERY_PASSWORD=misplaced"], "metadataBackup.agent.recoverySecret"),
    ([*managed, "metadataBackup.enabled=true"], "metadataBackup.existingSecret"),
    ([*managed, *backups, "metadataBackup.image="], "metadataBackup.image"),
    ([*managed, *backups, "archiveS3.existingSecret=backup-credentials"], "dedicated metadataBackup.existingSecret"),
    (["secrets.DEFNEX_BACKUP_S3_BUCKET=misplaced"], "metadataBackup.existingSecret"),
    (["metadataPostgres.mode=bundled", secret,"controlPlane.auth.enabled=false"], "controlPlane.auth.enabled"),
    (["metadataPostgres.mode=bundled", *auth], "metadataPostgres.existingSecret"),
    (["metadataPostgres.mode=external", secret, *auth], "metadataPostgres.external.host"),
    (["metadataPostgres.mode=invalid"], "metadataPostgres.mode"),
    ([archive], "metadataPostgres.mode"),
    ([*managed, archive, "controlPlane.enabled=false"], "controlPlane.enabled"),
    ([*managed, archive_ca], "archiveS3.existingSecret"),
    ([*managed, "secrets.DEFNEX_ARCHIVE_S3_BUCKET=misplaced"], "archiveS3.existingSecret"),
    ([*managed, "archiveS3.existingSecret=metadata-credentials"], "dedicated archiveS3.existingSecret"),
    ([*managed, archive, "existingSecret=archive-credentials"], "dedicated archiveS3.existingSecret"),
]:
    args = ["helm", "template", "defnex", "charts/defnex"]
    for value in values:
        args.extend(["--set", value])
    invalid = subprocess.run(
        args,
        capture_output=True,
        text=True,
    )
    assert invalid.returncode and reason in invalid.stderr

upgrade = subprocess.check_output(
    ["helm", "template", "defnex", "charts/defnex", "--is-upgrade", "--set", "image.tag=next"],
    text=True,
)
assert config(installed) == config(upgrade)
engine = config(upgrade)["jobs"][0]["engine"]
assert type(engine["max_batch_bytes"]) is int and engine["max_batch_bytes"] == 8388608
for name in ("defnex-ui-cp", "defnex-job-orders-sync-cp"):
    claim = next(doc for doc in upgrade.split("\n---") if "kind: PersistentVolumeClaim" in doc and f"name: {name}\n" in doc)
    assert "helm.sh/resource-policy: keep" in claim
    assert f"claimName: {name}\n" in upgrade
paused = render(
    alerts,
    "workspace.jobs[0].job_id=paused",
    "workspace.jobs[0].enabled=false",
    "workspace.jobs[0].source_db_id=bus",
    "workspace.jobs[0].target_db_id=archive",
    "workspace.jobs[0].checkpoint_path=paused.json",
    "workspace.jobs[0].target_options.auto_create_target=false",
    "workspace.jobs[0].source_options.partitions={0,1,3}",
    "workspace.jobs[0].source_options.partition_workers=2", "workspace.jobs[0].source_options.partition_index=0",
    "workspace.jobs[0].engine.snapshot_mode=initial_and_cdc",
    "workspace.jobs[0].engine.dlq.enabled=true",
    "workspace.jobs[0].engine.dlq.path=/var/lib/defnex/failed.jsonl",
    "workspace.databases.bus.engine=kafka",
    "workspace.databases.bus.hosts={k1:9092,k2:9092}",
    "workspace.databases.bus.kafka_topic=events",
)
assert "kind: PrometheusRule" not in paused
assert "name: defnex-job-paused-cp" in paused
assert "name: defnex-job-paused\n" not in paused
ws = config(paused)
assert ws["databases"]["bus"]["hosts"] == ["k1:9092", "k2:9092"]
assert ws["databases"]["bus"]["kafka_topic"] == "events"
job = ws["jobs"][0]
assert job["enabled"] is False
assert job["target_options"]["auto_create_target"] is False
assert job["source_options"]["partitions"] == [0, 1, 3]
assert job["source_options"]["partition_workers"] == 2 and job["source_options"]["partition_index"] == 0
assert job["engine"]["snapshot_mode"] == "initial_and_cdc"
assert job["engine"]["dlq"]["enabled"] is True

assert "replication.json:" not in installed
dashboards = render("grafana.dashboards=true")
assert "replication.json:" in dashboards and "availability.json:" in dashboards
assert "defnex-replication" in dashboards and "defnex-sla" in dashboards
assert 'grafana_dashboard: "1"' in dashboards
assert "defnex:worker_available" not in render(alerts)
custom = render(alerts, sla, "prometheus.alerts.sla.window=7d", "prometheus.alerts.sla.targetRatio=1",
                "prometheus.alerts.sla.queueFillRatio=0.75", "prometheus.alerts.sla.writeSeconds=90")
assert "[7d]" in custom and "vector(1)" in custom and ">= 0.75" in custom and "> 90" in custom
once = render(alerts, sla, "workspace.jobs[0].job_id=copy", "workspace.jobs[0].engine.snapshot_mode=initial_only")
assert "DefnexWorkerUnavailable" not in once
assert "defnex:worker_available" not in once and "DefnexWriteStalled" not in once
assert "DefnexBatchErrors" in once

assert "DefnexLogStorageHigh" not in render(alerts)
assert "DefnexLogExportFailed" not in render(alerts, *managed)
manifest = render(alerts, sla, "prometheus.serviceMonitor.enabled=true", *managed, archive, *siem)
monitor = manifest.split("kind: ServiceMonitor", 1)[1].split("---", 1)[0]
assert "component: worker" in monitor and "port: metrics" in monitor and "port: http" not in monitor
rule = next(doc for doc in manifest.split("\n---") if "kind: PrometheusRule" in doc)
assert "DefnexWorkerUnavailable" in rule
assert "defnex:availability_ratio" in rule and "DefnexAvailabilityBelowSLA" in rule
assert "DefnexLogStorageHigh" in rule and "DefnexLogArchiveUnhealthy" in rule
assert "DefnexLogExportFailed" in rule
assert "DefnexLogCleanupFailed" in rule
assert "DefnexSiemDelayed" in rule
out = Path("target/alert-check")
out.mkdir(parents=True, exist_ok=True)
(out / "rules.yml").write_text(textwrap.dedent(rule.split("\nspec:\n", 1)[1]))
print("Chart checks passed")
