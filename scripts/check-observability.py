"""Isolated end-to-end monitoring test. All webhook requests stay on the private Compose network."""
import base64
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, Request
from urllib.error import URLError

if not __debug__ or os.getenv("DEFNEX_TEST_MONITORING") != "1":
    sys.exit("Use DEFNEX_TEST_MONITORING=1 with Docker Compose and assertions enabled")
root = Path(__file__).resolve().parents[1]
stack = root / "deployment/observability"
project = "defnex-monitor-" + secrets.token_hex(8)
password = secrets.token_hex(22)
env = {k: v for k, v in os.environ.items() if not k.startswith(("DEFNEX_", "COMPOSE_"))}
env.update(DEFNEX_GRAFANA_PASSWORD=password, DEFNEX_WORKER_TARGET="fixture:8000",
           DEFNEX_GRAFANA_PORT="0", DEFNEX_PROMETHEUS_PORT="0", DEFNEX_ALERTMANAGER_PORT="0")
http = build_opener(ProxyHandler({}))


def request(url, data=None, method=None):
    headers = {"Content-Type": "application/json"}
    if url.startswith(grafana + "/"):
        headers["Authorization"] = "Basic " + base64.b64encode(("admin:" + password).encode()).decode()
    body = json.dumps(data).encode() if data is not None else None
    with http.open(Request(url, data=body, headers=headers, method=method), timeout=5) as response:
        raw = response.read()
        return json.loads(raw) if raw else True


def wait(label, predicate, limit=75):
    start = time.monotonic()
    while time.monotonic() - start < limit:
        try:
            value = predicate()
            if value:
                return value
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(1)
    raise AssertionError("Timeout waiting for " + label)


def query(expression):
    result = request(prom + "/api/v1/query?" + urlencode({"query": expression}))
    assert result["status"] == "success", expression
    return result["data"]["result"]


def address(service, port):
    result = compose("port", service, str(port)).strip()
    assert result.startswith("127.0.0.1:")
    return "http://" + result


(root / "target").mkdir(exist_ok=True)
with tempfile.TemporaryDirectory(dir=root / "target") as raw:
    tmp = Path(raw).resolve()
    # Exercise real rules with shorter test intervals, no production credentials.
    config = (stack / "alertmanager-webhook.yml").read_text().replace("30s", "1s").replace("5m", "2s")
    (tmp / "alertmanager.yml").write_text(config)
    (tmp / "keys").mkdir()
    (tmp / "keys/webhook-url").write_text("http://fixture:8000/hooks")
    (tmp / "keys").chmod(0o755)
    env.update(DEFNEX_ALERT_CONFIG=(tmp / "alertmanager.yml").as_posix(),
               DEFNEX_ALERT_SECRETS=(tmp / "keys").as_posix())
    rules = (stack / "rules.yml").read_text().replace("interval: 1m", "interval: 2s").replace("for: 5m", "for: 6s")
    (tmp / "rules.yml").write_text(rules)
    for path in [tmp / "rules.yml", tmp / "keys/webhook-url", tmp / "alertmanager.yml"]:
        path.chmod(0o644)
    fixture = (root / "scripts/monitor-fixture.py").as_posix()
    override = {"services": {
        "prometheus": {"volumes": [f"{tmp.as_posix()}/rules.yml:/etc/prometheus/rules.yml:ro"]},
        "fixture": {"image": "python@sha256:2dafa4c95926379dcc636436837cce19e084c7c42cf65f141e011529febca06e",
                    "command": ["python", "-B", "/fixture.py"], "volumes": [fixture + ":/fixture.py:ro"],
                    "ports": ["127.0.0.1:0:8000"]}}}
    (tmp / "override.json").write_text(json.dumps(override))

    def compose(*args, check=True):
        result = subprocess.run(["docker", "compose", "-p", project, "-f", stack / "compose.yaml",
                                 "-f", tmp / "override.json", *args], env=env, text=True, capture_output=True,
                                timeout=240)
        if check and result.returncode:
            raise AssertionError(result.stderr.replace(password, "***")[-2000:])
        return result.stdout

    try:
        compose("up", "-d")
        grafana = address("grafana", 3000)
        prom = address("prometheus", 9090)
        manager = address("alertmanager", 9093)
        receiver = address("fixture", 8000)
        wait("Grafana", lambda: request(grafana + "/api/health"))
        wait("OTLP delivery", lambda: query('defnex_pipeline_up{namespace="local",service="defnex-worker",pipeline_id="orders"}'))
        for metric in ["defnex_applied_bytes_total", "defnex_queue_fill_ratio", "defnex_replication_lag_seconds",
                       "defnex_events_applied_total", "defnex_checkpoint_age_seconds", "defnex_retries_total"]:
            assert query(metric), metric
        wait("availability", lambda: query("defnex:worker_available == 1"))
        wait("alert webhook", lambda: any(e["groupLabels"].get("alertname") == "DefnexQueueSaturated"
                                          and e["status"] == "firing" for e in request(receiver + "/events")))
        wait("byte rate", lambda: query("rate(defnex_applied_bytes_total[2m]) > 0"))
        for uid in ["defnex-replication", "defnex-sla"]:
            dashboard = wait(uid, lambda: request(grafana + "/api/dashboards/uid/" + uid))["dashboard"]
            assert len(dashboard["panels"]) >= 6
            for panel in dashboard["panels"]:
                for target in panel["targets"]:
                    expr = target["expr"].replace("$__rate_interval", "2m")
                    expr = expr.replace("$namespace", "local").replace("$service", "defnex-worker")
                    expr = expr.replace("$pipeline", "orders")
                    assert query(expr), (panel["title"], expr)
        assert request(grafana + "/api/datasources/uid/defnex-prom/health")["status"] == "OK"
        assert request(grafana + "/api/datasources/uid/defnex-am")["type"] == "alertmanager"
        request(receiver + "/drain", {})
        wait("resolved webhook", lambda: any(e["groupLabels"].get("alertname") == "DefnexQueueSaturated"
                                            and e["status"] == "resolved" for e in request(receiver + "/events")))
        assert query('max_over_time(ALERTS{alertname="DefnexQueueSaturated",alertstate="firing"}[5m])')
        now = datetime.now(timezone.utc)
        name = "DefnexTestMuted"
        silence = request(manager + "/api/v2/silences", {
            "matchers": [{"name": "alertname", "value": name, "isRegex": False, "isEqual": True}],
            "startsAt": now.isoformat(), "endsAt": (now + timedelta(minutes=5)).isoformat(),
            "createdBy": "integration-test", "comment": "Temporary isolated check"})["silenceID"]
        request(manager + "/api/v2/alerts", [{"labels": {"alertname": name, "service": "defnex-worker"},
                                              "startsAt": now.isoformat(), "endsAt": (now + timedelta(minutes=5)).isoformat()}])
        wait("silenced alert", lambda: any(silence in a["status"]["silencedBy"]
                                           for a in request(manager + "/api/v2/alerts")))
        time.sleep(2)
        assert all(e["groupLabels"]["alertname"] != name for e in request(receiver + "/events"))
        request(manager + "/api/v2/silence/" + silence, method="DELETE")
        wait("silence release", lambda: any(e["groupLabels"]["alertname"] == name for e in request(receiver + "/events")))
        print("Collector OTLP, Prometheus rules, Grafana panels, alert history, webhook and silence checks passed")
    except Exception:
        for svc in ("collector", "prometheus", "alertmanager", "grafana"):
            print(compose("logs", "--tail=5", svc, check=False).replace(password, "***")[-950:], file=sys.stderr)
        raise
    finally:
        compose("down", "-v", "--timeout", "5")
