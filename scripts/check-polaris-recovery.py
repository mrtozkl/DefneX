"""Induce a second-table interruption with a disposable Polaris catalog and S3 service."""
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import subprocess as sp
import sys
import tempfile
import threading
import time
from urllib.parse import urlencode

if not __debug__ or os.getenv("DEFNEX_TEST_POLARIS") != "1" or len(sys.argv) != 2:
    sys.exit("Set DEFNEX_TEST_POLARIS=1 and supply BINARY")

binary = str(Path(sys.argv[1]).resolve(strict=True))
polaris = "apache/polaris@sha256:995bc8a05662032b966fb8de4e4fc0c20e08e10eb7cc0f48ee98eb9b1994c101"
seaweed = re.search(r"image: (chrislusf/seaweedfs@sha256:\w+)", Path("docker-compose.test.yml").read_text())[1]
network = "catalog-" + secrets.token_hex(8)
secret = secrets.token_hex(24)
env = {k: v for k, v in os.environ.items() if not k.startswith(("DEFNEX_", "AWS_", "PG"))}
env.update(POSTGRES_PASSWORD=secrets.token_hex(24), BOOT_SECRET=secret,
           AWS_ACCESS_KEY_ID=secrets.token_hex(12), AWS_SECRET_ACCESS_KEY=secrets.token_hex(24),
           POLARIS_BOOTSTRAP_CREDENTIALS=f"POLARIS,root,{secret}")
nodes = []


def docker(*args, data=None):
    return sp.check_output(["docker", *args], text=True, timeout=90, input=data, env=env).strip()


def service(name, port, *args):
    cid = docker("run", "-d", "--pull=never", "--network", network, "--network-alias", name,
                 "-p", f"127.0.0.1::{port}", *args)
    assert re.fullmatch("[a-f0-9]{64}", cid)
    nodes.append(cid)
    address = docker("port", cid, f"{port}/tcp")
    assert re.fullmatch(r"127\.0\.0\.1:\d+", address)
    return cid, address


def call(endpoint, method, path, data=None, headers=None):
    c = HTTPConnection(endpoint, timeout=15)
    try:
        c.request(method, path, data, headers or {})
        r = c.getresponse()
        return r.status, r.read()
    finally:
        c.close()


def wait(func):
    for _ in range(75):
        try:
            status, body = func()
            if status in (200, 201, 204):
                return body
            if status in (400, 401, 403):
                raise AssertionError((status, body[:220]))
        except OSError:
            pass
        time.sleep(1)
    raise TimeoutError("Fixture did not become available")


def exercise(tmp):
    _, store = service("objects", 8333, seaweed, "server", "-s3", "-master.volumeSizeLimitMB=100")
    wait(lambda: call(store, "PUT", "/ice-test", b""))
    _, catalog = service("polaris", 8181, "-e", "POLARIS_BOOTSTRAP_CREDENTIALS",
                         "-e", "polaris.realm-context.realms=POLARIS", "-e", "AWS_REGION=us-west-2",
                         "-e", "AWS_ACCESS_KEY_ID", "-e", "AWS_SECRET_ACCESS_KEY",
                         "-e", "AWS_EC2_METADATA_DISABLED=true", polaris)
    login = urlencode(dict(grant_type="client_credentials", client_id="root",
                           client_secret=secret, scope="PRINCIPAL_ROLE:ALL"))
    token = json.loads(wait(lambda: call(catalog, "POST", "/api/catalog/v1/oauth/tokens", login,
                       {"Content-Type": "application/x-www-form-urlencoded"})))["access_token"]

    def api(method, path, data=None):
        headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json",
                   "Polaris-Realm": "POLARIS"}
        code, body = call(catalog, method, "/api/" + path, json.dumps(data) if data else None, headers)
        if code >= 300:
            raise AssertionError((code, path, body.decode(errors="replace").replace(secret, "***")[:400]))
        return json.loads(body) if body else None

    api("POST", "management/v1/catalogs", {"catalog": {
        "name": "lab", "type": "INTERNAL", "readOnly": False,
        "properties": {"default-base-location": "s3://ice-test"},
        "storageConfigInfo": {"storageType": "S3", "allowedLocations": ["s3://ice-test"],
                              "endpoint": "http://" + store, "endpointInternal": "http://objects:8333",
                              "region": "us-west-2", "pathStyleAccess": True, "stsUnavailable": True}}})
    tables = "catalog/v1/lab/namespaces/dx/tables/"
    api("POST", "catalog/v1/lab/namespaces", {"namespace": ["dx"]})
    print("Polaris catalog and namespace created")
    pg, addr = service("db", 5432, "-e", "POSTGRES_PASSWORD", "postgres:16-alpine", "-c", "wal_level=logical")
    docker("exec", pg, "sh", "-c", "until pg_isready -qh 127.0.0.1 -U postgres; do sleep 1; done")
    docker("exec", "-i", pg, "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", data="""
        CREATE TABLE a(id int PRIMARY KEY);
        CREATE TABLE b(id int PRIMARY KEY);
        CREATE PUBLICATION lab_pub FOR TABLE a,b;
        SELECT pg_create_logical_replication_slot('lab_slot','pgoutput');
        BEGIN; INSERT INTO a VALUES (1); INSERT INTO b VALUES (2); COMMIT;""")
    seen = []

    class Gate(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def forward(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if self.command == "POST" and self.path.endswith("/tables/b"):
                seen.append(("b", 503))
                self.send_error(503)
                return
            headers = {k: v for k, v in self.headers.items() if k.lower() in ("authorization", "content-type")}
            status, raw = call(catalog, self.command, self.path, body, headers)
            if self.command == "POST" and self.path.endswith("/tables/a"):
                seen.append(("a", status))
            if status >= 400 and status != 404:
                print("Catalog response", status, self.path.split("?")[0], raw[:180])
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        do_GET = do_POST = forward

    with ThreadingHTTPServer(("127.0.0.1", 0), Gate) as proxy:
        threading.Thread(target=proxy.serve_forever, daemon=True).start()
        config = f"""pipeline_id="partial"
[engine]
snapshot_mode="cdc_only"
batch_size=2
batch_timeout_ms=2000
max_retries=2
[checkpoint]
path="progress.json"
[source]
engine="postgres"
host="127.0.0.1"
port={addr.split(':')[1]}
database="postgres"
username="postgres"
password="${{POSTGRES_PASSWORD}}"
publication_name="lab_pub"
slot_name="lab_slot"
[target]
engine="iceberg"
default_namespace="dx"
auto_create_target=true
[target.catalog]
catalog_uri="http://127.0.0.1:{proxy.server_port}/api/catalog"
warehouse="lab"
client_id="root"
client_secret="${{BOOT_SECRET}}"
scope="PRINCIPAL_ROLE:ALL"
[target.s3]
bucket="ice-test"
region="us-west-2"
endpoint="http://{store}"
access_key_id="${{AWS_ACCESS_KEY_ID}}"
secret_access_key="${{AWS_SECRET_ACCESS_KEY}}"
format="parquet"
"""
        for name in ("a", "b"):
            config += f"""[[mappings]]
source_namespace="public"
source_name="{name}"
target_namespace="dx"
target_name="{name}"
key_columns=["id"]
"""
        (tmp / "config.toml").write_text(config)
        try:
            r = sp.run([binary, "run", "--config", "config.toml", "--max-batches", "1"],
                       capture_output=True, text=True, env=env, cwd=tmp, timeout=90)
        finally:
            proxy.shutdown()
    message = r.stderr + r.stdout
    for value in (secret, token, env["POSTGRES_PASSWORD"], env["AWS_SECRET_ACCESS_KEY"]):
        message = message.replace(value, "***")
    assert r.returncode != 0 and "partially committed" in message, (seen, message[-450:])
    assert seen == [("a", 200), ("b", 503)], seen
    assert not (tmp / "progress.json").exists()
    first, second = [api("GET", tables + n)["metadata"] for n in ("a", "b")]
    assert len(first["snapshots"]) == 1 and not second.get("snapshots")
    assert first["current-snapshot-id"] == first["snapshots"][0]["snapshot-id"]
    print("Single committed snapshot, empty second table and no source checkpoint after HTTP 503")
    # Read the committed snapshot through the actual catalog endpoint. Only the first
    # table may be visible to a new consumer even though the second data file exists.
    def query(statement):
        return docker("exec", "-i", pg, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                      "-U", "postgres", data=statement)

    query("CREATE TABLE recovered(id bigint PRIMARY KEY)")
    (tmp / "readback.toml").write_text(f"""pipeline_id="readback"
[engine]
snapshot_mode="cdc_only"
batch_size=1
max_retries=0
[checkpoint]
path="readback.json"
[source]
engine="iceberg"
namespace="dx"
tables=["a","b"]
[source.catalog]
catalog_uri="http://{catalog}/api/catalog"
warehouse="lab"
client_id="root"
client_secret="${{BOOT_SECRET}}"
scope="PRINCIPAL_ROLE:ALL"
[source.s3]
bucket="ice-test"
region="us-west-2"
endpoint="http://{store}"
access_key_id="${{AWS_ACCESS_KEY_ID}}"
secret_access_key="${{AWS_SECRET_ACCESS_KEY}}"
format="parquet"
[target]
engine="postgres"
host="127.0.0.1"
port={addr.split(':')[1]}
database="postgres"
username="postgres"
password="${{POSTGRES_PASSWORD}}"
auto_create_target=false
[[mappings]]
source_namespace="dx"
source_name="a"
target_namespace="public"
target_name="recovered"
key_columns=["id"]
""")
    result = sp.run([binary, "run", "--config", "readback.toml", "--max-batches", "1"],
                    capture_output=True, text=True, env=env, cwd=tmp, timeout=40)
    assert result.returncode == 0, result.stderr.replace(secret, "***").replace(token, "***")[-350:]
    assert query("SELECT array_agg(id) FROM recovered") == "{1}"
    print("DefneX read back exactly the committed row through Polaris and S3")


docker("network", "create", network)
try:
    with tempfile.TemporaryDirectory() as path:
        exercise(Path(path))
finally:
    if nodes:
        docker("rm", "-fv", *reversed(nodes))
    docker("network", "rm", network)
