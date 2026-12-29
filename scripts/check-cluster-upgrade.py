"""Exercise two Helm versions, external PostgreSQL and CNI policy on a disposable cluster."""
import json
import os
from pathlib import Path
import re
import secrets
import subprocess as sp
import sys
import tempfile
import time

if not __debug__ or os.getenv("DEFNEX_TEST_CLUSTER") != "1" or len(sys.argv) != 4:
    sys.exit("Set DEFNEX_TEST_CLUSTER=1 and supply CONTEXT OLD_TAG NEW_TAG")
context, old, new = sys.argv[1:]
assert re.fullmatch(r"(?:kind-)?defnex-lab[-a-z0-9]*", context)
assert old != new and all(re.fullmatch(r"[a-z0-9.-]+", x) for x in (old, new))
namespace = "acceptance-" + secrets.token_hex(5)
clients = namespace + "-clients"
jobs = ("alpha", "beta")
pw = {name: secrets.token_hex(24) for name in (*jobs, "pg", "meta", "ui")}
created = []
host = f"fixture.{namespace}.svc.cluster.local"


def run(*args, data=None):
    result = sp.run(args, input=data, capture_output=True, text=True, timeout=180)
    if result.returncode:
        message = result.stderr[-500:]
        for secret in pw.values():
            message = message.replace(secret, "***")
        raise RuntimeError(f"{args[0]} failed {message}")
    return result.stdout.strip()


def k(*args, ns=namespace, data=None):
    return run("kubectl", "--context", context, "-n", ns, *args, data=data)


def create(kind, name, ns=namespace, labels=None, **fields):
    obj = dict(apiVersion="v1", kind=kind, metadata=dict(name=name, labels=labels or {}), **fields)
    k("create", "-f", "-", ns=ns, data=json.dumps(obj))


def certificate():
    with tempfile.TemporaryDirectory() as work:
        def openssl(*args):
            sp.run([os.getenv("DEFNEX_TEST_OPENSSL", "openssl"), *args], cwd=work,
                   capture_output=True, check=True, timeout=25)

        openssl("req", "-new", "-x509", "-newkey", "rsa:2048", "-days", "2", "-nodes",
                "-subj", "/CN=acceptance-root", "-keyout", "root.key", "-out", "ca.crt",
                "-addext", "basicConstraints=critical,CA:TRUE")
        openssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=" + host,
                "-keyout", "server.key", "-out", "server.csr")
        (Path(work) / "ext").write_text(f"subjectAltName=DNS:{host}\nextendedKeyUsage=serverAuth\n")
        openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.crt", "-CAkey", "root.key",
                "-CAcreateserial", "-days", "2", "-extfile", "ext", "-out", "server.crt")
        create("Secret", "pg-tls", stringData={n: (Path(work) / n).read_text()
                                                for n in ("server.crt", "server.key")})
        create("Secret", "trust", stringData={"ca.crt": (Path(work) / "ca.crt").read_text()})


def sql(query, db="postgres"):
    return k("exec", "-i", "fixture", "--", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
             "-U", "postgres", "-d", db, data=query)


def provision():
    certificate()
    create("Secret", "meta", stringData={"app-password": pw["meta"]})
    create("Secret", "login", stringData={"DEFNEX_UI_PASSWORD": pw["ui"],
                                          "DEFNEX_UI_ROLES": '{"local:admin":"viewer"}'})
    create("Secret", "links", stringData={"DEFNEX_DB_ALPHA": pw["alpha"],
                                          "DEFNEX_DB_BETA": pw["beta"], "UNUSED": secrets.token_hex(20)})
    create("Secret", "bootstrap", stringData={"POSTGRES_PASSWORD": pw["pg"],
                                               "DEFNEX_METADATA_PASSWORD": pw["meta"]})
    create("ConfigMap", "init", data={"start.sql": Path("charts/defnex/files/bootstrap.sql").read_text()})
    create("Service", "fixture", spec=dict(selector=dict(app="db"), ports=[dict(port=5432)]))
    start = """cp /tls/server.* /tmp/
chown postgres:postgres /tmp/server.*
chmod 600 /tmp/server.key
exec docker-entrypoint.sh postgres -c wal_level=logical -c ssl=on -c ssl_cert_file=/tmp/server.crt -c ssl_key_file=/tmp/server.key"""
    pg = dict(name="db", image="postgres:16-alpine", imagePullPolicy="Never",
              command=["sh", "-ec", start], envFrom=[dict(secretRef=dict(name="bootstrap"))],
              env=[dict(name="POSTGRES_DB", value="defnex")],
              volumeMounts=[dict(name="init", mountPath="/docker-entrypoint-initdb.d"),
                            dict(name="cert", mountPath="/tls")],
              readinessProbe={"exec": dict(command=["pg_isready", "-h", "127.0.0.1",
                                                      "-U", "postgres"]), "periodSeconds": 2})
    create("Pod", "fixture", labels=dict(app="db"),
           spec=dict(automountServiceAccountToken=False, containers=[pg],
                     volumes=[dict(name="init", configMap=dict(name="init")),
                              dict(name="cert", secret=dict(secretName="pg-tls"))]))
    for ns, name, label in ((clients, "allowed", "gateway"), (clients, "denied", "other"),
                             (namespace, "wrong-namespace", "gateway")):
        create("Pod", name, ns, labels=dict(app=label), spec=dict(
            automountServiceAccountToken=False, containers=[dict(name="probe",
                image="python:3.13-alpine", imagePullPolicy="Never", command=["sleep", "3600"])]))
    for ns in created:
        k("wait", "pods", "--all", "--for=condition=Ready", "--timeout=100s", ns=ns)
    for name in jobs:
        sql(f"""CREATE ROLE {name} LOGIN REPLICATION PASSWORD '{pw[name]}';
            CREATE TABLE src_{name}(id int PRIMARY KEY);
            CREATE TABLE dst_{name}(id int PRIMARY KEY);
            GRANT SELECT ON src_{name} TO {name};
            GRANT SELECT, INSERT, UPDATE, DELETE ON dst_{name} TO {name};
            CREATE PUBLICATION pub_{name} FOR TABLE src_{name};
            INSERT INTO src_{name} VALUES (1);""")


def release(tag, allow=False, install=False):
    dbs, blocks, keys, definitions = [], [], [], []
    for name in jobs:
        key = "DEFNEX_DB_" + name.upper()
        keys.append(key)
        definitions.append(dict(job_id=name, secretKeys=[key], checkpointSize="64Mi"))
        dbs.append(f"""[databases.{name}]
engine="postgres"
host="{host}"
port=5432
database="postgres"
username="{name}"
password="${{{key}}}"
""")
        blocks.append(f"""[[jobs]]
job_id="{name}"
source_db_id="{name}"
target_db_id="{name}"
checkpoint_path="{name}.json"
[jobs.source_options]
slot_name="slot_{name}"
publication_name="pub_{name}"
[jobs.engine]
snapshot_mode="initial_and_cdc"
batch_timeout_ms=100
[jobs.target_options]
auto_create_target=false
[[jobs.mappings]]
source_namespace="public"
source_name="src_{name}"
target_namespace="public"
target_name="dst_{name}"
key_columns=["id"]
""")
    peers = [dict(namespace=clients, podLabels=dict(app="gateway"))] if allow else []
    values = dict(image=dict(repository="defnex", tag=tag, pullPolicy="Never"),
                  existingSecret="links", controlPlane=dict(auth=dict(passwordSecret="login"),
                  networkPolicy=dict(allowedClients=peers)),
                  metadataPostgres=dict(mode="external", existingSecret="meta",
                                        external=dict(host=host, caSecret="trust", tls=True)),
                  workspace=dict(rawToml="\n".join(dbs + blocks), secretKeys=keys, jobs=definitions))
    run("helm", "--kube-context", context, "-n", namespace, "install" if install else "upgrade",
        "defnex", "charts/defnex", "-f", "-", data=json.dumps(values))
    for deployment in json.loads(k("get", "deploy", "-o", "json"))["items"]:
        k("rollout", "status", "deploy/" + deployment["metadata"]["name"], "--timeout=95s")


def probe(name, allowed=False):
    ns = namespace if name == "wrong-namespace" else clients
    outcome = k("exec", "-i", name, "--", "python", "-", ns=ns, data=f"""
import http.client, socket
ip = socket.gethostbyname('defnex-ui.{namespace}.svc.cluster.local')
def request(path):
    conn = http.client.HTTPConnection(ip,8080,timeout=3)
    conn.request("GET",path)
    return conn.getresponse().status
try:
    root=request('/')
except (TimeoutError, ConnectionRefusedError):
    print('blocked')
else:
    print(root, request('/api/workspace'))
""")
    assert outcome == ("303 401" if allowed else "blocked"), (name, outcome)
    print("Network", ns, name, outcome)


def inspect(tag):
    found = set()
    for pod in json.loads(k("get", "pods", "-l", "app.kubernetes.io/instance=defnex", "-o", "json"))["items"]:
        spec = pod["spec"]
        c = spec["containers"][0]
        assert c["image"] == "defnex:" + tag and spec["automountServiceAccountToken"] is False
        assert not c.get("envFrom")
        job = pod["metadata"]["labels"].get("defnex.io/job", "ui")
        found.add(job)
        refs = [x["valueFrom"]["secretKeyRef"] for x in c["env"] if "secretKeyRef" in x.get("valueFrom", {})]
        expected = jobs if job == "ui" else (job,)
        assert {r["key"] for r in refs if r["name"] == "links"} == {"DEFNEX_DB_" + j.upper() for j in expected}
        assert {r["name"] for r in refs} == ({"links","meta","login"} if job == "ui" else {"links","meta"})
    assert found == {*jobs, "ui"}
    return {o["metadata"]["name"]: o["metadata"]["uid"] for o in
            json.loads(k("get", "pvc", "-o", "json"))["items"]}


def check_data(expected):
    for _ in range(45):
        if all(sql(f"SELECT array_agg(id ORDER BY id) FROM dst_{j}") == expected for j in jobs):
            return
        time.sleep(1)
    raise RuntimeError("CDC has not reached expected rows")


def management(q):
    return sql(q, "defnex")


try:
    for ns in (namespace, clients):
        k("create", "namespace", ns)
        created.append(ns)
    provision()
    print("PostgreSQL and probes ready")
    release(old, install=True)
    ids = inspect(old)
    assert len(ids) >= 2
    probe("allowed")
    version = "SELECT max(version) FROM defnex.schema_migrations"
    assert management(version) == "11"
    check_data("{1}")
    sql("INSERT INTO src_alpha VALUES(2); INSERT INTO src_beta VALUES(2);")
    check_data("{1,2}")
    k("scale", "deployment", "--all", "--replicas=0")
    k("wait", "pods", "-l", "app.kubernetes.io/instance=defnex", "--for=delete", "--timeout=90s")
    checkpoint = "SELECT pipeline_id,batch_seq FROM defnex.checkpoints ORDER BY 1"
    before = management(checkpoint)
    assert len(before.splitlines()) == 2
    sql("UPDATE dst_alpha SET id=10 WHERE id=1; INSERT INTO src_alpha VALUES(3); INSERT INTO src_beta VALUES(3);")
    print("Schema 11 with both workers stopped, new records committed")
    release(new, allow=True)
    assert inspect(new) == ids
    assert management(version) == "12"
    for _ in range(40):
        if sql("SELECT array_agg(id ORDER BY id) FROM dst_alpha") == "{2,3,10}" and \
                sql("SELECT array_agg(id ORDER BY id) FROM dst_beta") == "{1,2,3}":
            break
        time.sleep(1)
    else:
        raise RuntimeError("Workers did not resume without replay")
    after = management(checkpoint)
    assert len(after.splitlines()) == 2
    for b, a in zip(before.splitlines(), after.splitlines()):
        assert b.split("|")[0] == a.split("|")[0] and int(b.split("|")[1]) < int(a.split("|")[1])
    assert management("""SELECT bool_and(ssl) FROM pg_stat_ssl JOIN pg_stat_activity USING(pid)
                       WHERE datname='defnex' AND usename='defnex'""") == "t"
    probe("allowed", True)
    probe("denied")
    probe("wrong-namespace")
    print("Upgrade 11 -> 12, TLS, PVC identity, scoped Secrets and CDC resume passed")
except Exception:
    if namespace in created:
        print(k("get", "pods"))
        for item in json.loads(k("get", "pods", "-o", "json"))["items"]:
            if item["metadata"]["name"].startswith("defnex"):
                try:
                    lines = k("logs", item["metadata"]["name"], "--tail=4")
                    for secret in pw.values():
                        lines = lines.replace(secret, "***")
                    print(lines[-450:])
                except RuntimeError:
                    pass
    raise
finally:
    for ns in reversed(created):
        k("delete", "namespace", ns, "--wait=false")
