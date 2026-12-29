"""Run a Helm install, upgrade and rollback in a new single-node kind cluster."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time

if not __debug__ or os.getenv("DEFNEX_TEST_KIND") != "1" or len(sys.argv) not in (2, 3):
    sys.exit(
        "Use DEFNEX_TEST_KIND=1 python3 -B scripts/check-metadata-kind.py PATH_TO_DEFNEX [LOCAL_WORKER_IMAGE]"
    )
for command in ("docker", "kind", "kubectl", "helm"):
    if not shutil.which(command):
        sys.exit("Missing " + command)

binary = Path(sys.argv[1]).resolve(strict=True)
worker_image = sys.argv[2] if len(sys.argv) == 3 else None
if worker_image and not re.fullmatch(r"defnex:[a-zA-Z0-9_.-]+", worker_image):
    sys.exit("Use a local, explicitly tagged defnex worker image")
chart = Path(__file__).resolve().parents[1] / "charts/defnex"
node = "kindest/node:v1.34.0@sha256:7416a61b42b1662ca6ca89f02028ac133a309a2a30ba309614e8ec94d976dc5a"
name = "defnex-test-" + secrets.token_hex(8)
context = "kind-" + name
env = {
    k: v for k, v in os.environ.items() if not k.startswith(("DEFNEX_", "KUBE", "HELM_", "KIND_", "PG"))
}
env["KIND_EXPERIMENTAL_PROVIDER"] = "docker"
db_password = secrets.token_hex(24)
resource = "defnex-metadata-pg"


def run(*args, data=None, timeout=300):
    return subprocess.check_output(
        args, input=data, env=env, text=True, encoding="utf-8", timeout=timeout
    ).strip()


def kubectl(*args, data=None):
    return run("kubectl", "--context", context, *args, data=data, timeout=75)


def release(operation, *values):
    run("helm", "--kube-context", context, operation, "defnex", *values, "--wait", "--timeout", "3m")
    kubectl("rollout", "status", "deployment/" + resource, "--timeout=60s")


@contextmanager
def forward():
    # kubectl chooses a free loopback port. No kubeconfig from the host is used.
    command = [
        "kubectl",
        "--context",
        context,
        "port-forward",
        "--address=127.0.0.1",
        "deployment/" + resource,
        ":5432",
    ]
    with subprocess.Popen(command, env=env, text=True, stdout=subprocess.PIPE) as proc:
        try:
            match = re.match(r"Forwarding from 127\.0\.0\.1:(\d+) -> 5432", proc.stdout.readline())
            assert match, "port-forward did not start"
            yield dict(
                env,
                DEFNEX_METADATA_HOST="127.0.0.1",
                DEFNEX_METADATA_PORT=match[1],
                DEFNEX_METADATA_TLS="false",
                DEFNEX_METADATA_PASSWORD=db_password,
            )
        finally:
            proc.terminate()


def verify(stage, initial=False):
    claim = json.loads(kubectl("get", "pvc", resource, "-o", "json"))
    assert claim["status"]["phase"] == "Bound"
    assert claim["metadata"]["annotations"]["helm.sh/resource-policy"] == "keep"
    pods = json.loads(kubectl("get", "pods", "-l", "app.kubernetes.io/component=metadata", "-o", "json"))
    active = [p for p in pods["items"] if "deletionTimestamp" not in p["metadata"]]
    assert len(active) == 1
    with forward() as config:

        def cli(*args):
            return subprocess.check_output([binary, "metadata", *args], env=config, timeout=35)

        if initial:
            assert b"metadata schema" in cli("init")
            cli("retention", "configure", "--expected-version", "1", "--audit-days", "137")
        policy = json.loads(cli("retention", "status"))["policy"]
        assert policy["version"] == 2 and policy["audit_days"] == 137
    print("Verified persistent metadata after " + stage, flush=True)
    return claim["metadata"]["uid"], active[0]["metadata"]["uid"]


def sql(query):
    return kubectl(
        "exec",
        "-i",
        "deployment/" + resource,
        "--",
        "psql",
        "-XqAt",
        "-U",
        "postgres",
        "-v",
        "ON_ERROR_STOP=1",
        "-d",
        "defnex",
        data=query + "\n",
    )


def takeover(directory):
    # All roles, control tables and test data belong to this disposable cluster.
    sql(
        r"""
\getenv password DEFNEX_METADATA_PASSWORD
CREATE ROLE fixture LOGIN REPLICATION PASSWORD :'password';
GRANT CONNECT,CREATE ON DATABASE defnex TO fixture;
CREATE SCHEMA stream AUTHORIZATION fixture;
SET ROLE fixture;
CREATE TABLE stream.input(id int PRIMARY KEY,label text NOT NULL);
CREATE TABLE stream.output(LIKE stream.input INCLUDING ALL);
CREATE TABLE stream.writes(id int UNIQUE);
CREATE FUNCTION stream.applied() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO stream.writes VALUES(NEW.id); RETURN NEW; END $$;
CREATE TRIGGER only_once AFTER INSERT OR UPDATE ON stream.output FOR EACH ROW EXECUTE FUNCTION stream.applied();
CREATE PUBLICATION kind_pub FOR TABLE stream.input;
SELECT pg_create_logical_replication_slot('kind_slot','pgoutput');
INSERT INTO stream.input VALUES(1,'primary');
"""
        + (chart.parents[1] / "deployment/postgres/worker-epochs.sql").read_text()
        + (chart.parents[1] / "deployment/postgres/transaction-receipts.sql").read_text()
    )
    workspace = Path(directory) / "workspace.toml"
    connection = f"""
engine="postgres"
host="{resource}"
database="defnex"
username="fixture"
password="${{DEFNEX_METADATA_PASSWORD}}"
"""
    workspace.write_text(
        f"""[databases.src]
{connection}
[databases.dst]
{connection}
[[jobs]]
job_id="kind_job"
source_db_id="src"
target_db_id="dst"
checkpoint_path="kind.json"
[jobs.source_options]
slot_name="kind_slot"
publication_name="kind_pub"
[jobs.target_options]
auto_create_target=false
[jobs.engine]
preserve_transactions=true
target_fencing=true
transaction_receipts=true
batch_size=1
batch_timeout_ms=100
[[jobs.mappings]]
source_namespace="stream"
source_name="input"
target_namespace="stream"
target_name="output"
key_columns=["id"]
"""
    )
    with forward() as config:
        subprocess.check_call(
            [binary, "metadata", "workspace-import", "--path", workspace],
            env=config,
            cwd=directory,
            timeout=45,
        )

    def start(pod, standby=False):
        args = ["run", "--job", "kind_job"] + (["--standby"] if standby else [])
        # Port forwarding reaches the deployment directly. After a rollback the
        # Service can still route to the terminating PostgreSQL pod. Probe it
        # from the worker's network namespace before starting the worker once.
        readiness = {
            "name": "wait-for-metadata",
            "image": "postgres:16-alpine",
            "imagePullPolicy": "Never",
            "securityContext": {
                "allowPrivilegeEscalation": False,
                "capabilities": {"drop": ["ALL"]},
                "runAsNonRoot": True,
                "runAsUser": 70,
            },
            "command": ["sh", "-ec"],
            "args": [
                'for i in $(seq 1 12); do '
                'pg_isready -h "$1" -U defnex -d defnex -t 2 && exit 0; '
                'sleep 1; done; exit 1',
                "wait-for-metadata",
                resource,
            ],
        }
        container = {
            "name": "worker",
            "image": worker_image,
            "imagePullPolicy": "Never",
            "args": args,
            "securityContext": {
                "allowPrivilegeEscalation": False,
                "capabilities": {"drop": ["ALL"]},
                "runAsNonRoot": True,
            },
            "env": [
                {"name": "DEFNEX_METADATA_HOST", "value": resource},
                {"name": "DEFNEX_METADATA_TLS", "value": "false"},
                {"name": "RUST_LOG", "value": "info"},
                {
                    "name": "DEFNEX_METADATA_PASSWORD",
                    "valueFrom": {"secretKeyRef": {"name": "db-test", "key": "app-password"}},
                },
            ],
        }
        kubectl(
            "create",
            "-f",
            "-",
            data=json.dumps(
                {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "metadata": {
                        "name": pod,
                        # Match the Helm worker selector required by the bundled
                        # PostgreSQL ingress policy on network-policy-aware CNIs.
                        "labels": {
                            "app.kubernetes.io/name": "defnex",
                            "app.kubernetes.io/instance": "defnex",
                            "app.kubernetes.io/component": "worker",
                        },
                    },
                    "spec": {
                        "automountServiceAccountToken": False,
                        "enableServiceLinks": False,
                        "restartPolicy": "Never",
                        "initContainers": [readiness],
                        "containers": [container],
                    },
                }
            ),
        )
        kubectl("wait", "--for=condition=Ready", "pod/" + pod, "--timeout=50s")

    def wait_until(test, label):
        deadline = time.monotonic() + 65
        while time.monotonic() < deadline:
            if test():
                return
            time.sleep(1)
        raise RuntimeError("Timed out waiting for " + label)

    def watcher():
        return sql(
            "SELECT pid FROM pg_stat_activity WHERE datname=current_database() "
            "AND state='idle' AND query LIKE 'SELECT r.run_id, s.effective_state,%' "
            "AND query LIKE '%FROM defnex.pipeline_runs r JOIN defnex.run_status s%'"
        )

    def disconnect_watch(pod):
        wait_until(
            lambda: "standby waiting" in kubectl("logs", pod, "-c", "worker"),
            "standby registration",
        )
        wait_until(lambda: watcher().isdigit(), "idle watch session")
        pid = watcher()
        assert pid.isdigit()
        assert sql(f"SELECT pg_terminate_backend({pid},5000)") == "t"
        return pid

    primary = "test-primary"
    fallback = "test-standby"
    replacement = "test-stop-during-reconnect"
    try:
        start(primary)
        wait_until(
            lambda: sql("SELECT batch_seq FROM defnex.checkpoints WHERE pipeline_id='kind_job'") == "1",
            "first checkpoint",
        )
        run_id = sql("SELECT run_id FROM defnex.pipeline_runs WHERE pipeline_id='kind_job'")
        assert run_id.isdigit()
        start(fallback, True)
        # Drop just the read-only watch in this disposable database. The same Pod
        # must re-register without starting another run while the owner is alive.
        watch_pid = disconnect_watch(fallback)
        wait_until(
            lambda: (pid := watcher()).isdigit() and pid != watch_pid,
            "standby reconnection",
        )
        assert sql("SELECT count(*) FROM defnex.pipeline_runs WHERE pipeline_id='kind_job'") == "1"
        # Target the selected Pod's container in the newly created kind node only.
        pod = json.loads(kubectl("get", "pod", primary, "-o", "json"))
        cid = pod["status"]["containerStatuses"][0]["containerID"]
        assert pod["spec"]["nodeName"] == name + "-control-plane" and re.fullmatch(
            "containerd://[0-9a-f]{64}", cid
        )
        run(
            "docker",
            "exec",
            name + "-control-plane",
            "ctr",
            "-n",
            "k8s.io",
            "tasks",
            "kill",
            "--signal",
            "SIGKILL",
            cid.split("//")[1],
        )
        sql("INSERT INTO stream.input VALUES(2,'after takeover')")
        wait_until(
            lambda: sql("SELECT batch_seq FROM defnex.checkpoints WHERE pipeline_id='kind_job'") == "2",
            "standby delivery",
        )
        assert sql("SELECT count(*) FROM stream.writes") == "2"
        assert (
            sql("SELECT string_agg(label,',' ORDER BY id) FROM stream.output")
            == "primary,after takeover"
        )
        assert (
            sql(
                f"SELECT count(*) FROM defnex.pipeline_runs r JOIN defnex_control.worker_epochs w ON w.epoch=r.run_id AND w.pipeline_id=r.pipeline_id WHERE r.takeover_of={run_id} AND r.run_id>{run_id} AND r.finished_at IS NULL"
            )
            == "1"
        )
        assert sql(f"SELECT state FROM defnex.pipeline_runs WHERE run_id={run_id}") == "interrupted"
        # A stop recorded while a new standby is disconnected must still win.
        start(replacement, True)
        disconnect_watch(replacement)
        assert sql(
            "UPDATE defnex.pipeline_runs SET stop_requested=true "
            "WHERE pipeline_id='kind_job' AND finished_at IS NULL RETURNING run_id"
        ).isdigit()
        wait_until(
            lambda: "standby disarmed" in kubectl("logs", replacement, "-c", "worker"),
            "standby respecting the stop after reconnect",
        )
        assert sql("SELECT count(*) FROM defnex.pipeline_runs WHERE pipeline_id='kind_job'") == "2"
        assert sql("SELECT count(*) FROM stream.writes") == "2"
        print(
            "Standby reconnect, worker SIGKILL, takeover, single application and planned stop passed",
            flush=True,
        )
    except Exception:
        for pod in (primary, fallback, replacement):
            try:
                print(kubectl("logs", pod, "-c", "wait-for-metadata", "--tail=12"))
                print(kubectl("logs", pod, "-c", "worker", "--tail=10").replace(db_password, "***"))
            except subprocess.SubprocessError:
                pass
        raise


with tempfile.TemporaryDirectory() as raw:
    kubeconfig = str(Path(raw).resolve() / "test.kubeconfig")
    env["KUBECONFIG"] = kubeconfig
    args = [
        chart,
        "--set",
        "metadataPostgres.mode=bundled",
        "--set",
        "metadataPostgres.existingSecret=db-test",
        "--set",
        "controlPlane.enabled=false",
        "--set-json",
        "workspace.jobs=[]",
    ]
    if subprocess.run(
        ["docker", "image", "inspect", "postgres:16-alpine"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    ).returncode:
        run("docker", "pull", "postgres:16-alpine")
    try:
        run(
            "kind",
            "create",
            "cluster",
            "--name",
            name,
            "--kubeconfig",
            kubeconfig,
            "--image",
            node,
            "--wait",
            "120s",
            timeout=480,
        )
        assert run("kubectl", "config", "current-context") == context
        run("kind", "load", "docker-image", "--name", name, "postgres:16-alpine")
        kubectl(
            "create",
            "-f",
            "-",
            data=json.dumps(
                {
                    "apiVersion": "v1",
                    "kind": "Secret",
                    "metadata": {"name": "db-test"},
                    "stringData": {
                        "app-password": db_password,
                        "postgres-password": secrets.token_hex(24),
                    },
                }
            ),
        )
        release("install", *args)
        claim, original = verify("install", initial=True)
        if worker_image:
            run("kind", "load", "docker-image", "--name", name, worker_image)
            sql("ALTER SYSTEM SET wal_level='logical';")
        # A new resource request rolls the actual PostgreSQL pod while its PVC stays bound.
        release(
            "upgrade",
            *args,
            "--set",
            "metadataPostgres.bundled.resources.requests.cpu=125m",
            "--set",
            "grafana.dashboards=true",
        )
        upgraded, replacement = verify("upgrade")
        assert upgraded == claim and replacement != original
        dashboards = json.loads(kubectl("get", "configmap", "defnex-dashboards", "-o", "json"))["data"]
        assert {json.loads(d)["uid"] for d in dashboards.values()} == {
            "defnex-sla",
            "defnex-replication",
        }
        release("rollback", "1")
        restored, reverted = verify("rollback")
        assert restored == claim and reverted != replacement
        assert not kubectl("get", "configmap", "defnex-dashboards", "--ignore-not-found")
        print("Helm database upgrade, dashboard ConfigMap and rollback passed")
        if worker_image:
            takeover(raw)
    except Exception:
        if Path(kubeconfig).is_file():
            try:
                print(kubectl("get", "pods,pvc"))
                print(kubectl("get", "events", "--sort-by=.metadata.creationTimestamp")[-1800:])
            except subprocess.SubprocessError:
                pass
        raise
    finally:
        run("kind", "delete", "cluster", "--name", name, "--kubeconfig", kubeconfig)
