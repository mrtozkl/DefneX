"""Render the chart, check worker settings and extract the rules for promtool."""
from pathlib import Path
import subprocess
import textwrap
import tomllib


def render(*values):
    args = ["helm", "template", "defnex", "charts/defnex"]
    for value in values:
        args.extend(["--set", value])
    return subprocess.check_output(args, text=True)


def config(manifests):
    block = manifests.split("defnex.toml: |\n", 1)[1].split("\n---", 1)[0]
    return tomllib.loads(textwrap.dedent(block))


alerts = "prometheus.alerts.enabled=true"
installed = render()
assert "kind: PrometheusRule" not in installed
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
assert job["engine"]["snapshot_mode"] == "initial_and_cdc"
assert job["engine"]["dlq"]["enabled"] is True

once = render(alerts, "workspace.jobs[0].job_id=copy", "workspace.jobs[0].engine.snapshot_mode=initial_only")
assert "DefnexWorkerUnavailable" not in once
assert "DefnexBatchErrors" in once

manifest = render(alerts, "prometheus.serviceMonitor.enabled=true")
rule = next(doc for doc in manifest.split("\n---") if "kind: PrometheusRule" in doc)
assert "DefnexWorkerUnavailable" in rule
out = Path("target/alert-check")
out.mkdir(parents=True, exist_ok=True)
(out / "rules.yml").write_text(textwrap.dedent(rule.split("\nspec:\n", 1)[1]))
print("Chart checks passed")
