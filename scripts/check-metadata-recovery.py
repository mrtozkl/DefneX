"""Verify the v2 upgrade, archival and a logical restore in the disposable CI cluster."""
import gzip
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import uuid


if os.environ.get("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 3 or not __debug__:
    sys.exit("Requires a disposable test container ID and a built DefneX executable")
container, binary = sys.argv[1:]
if not re.fullmatch("[0-9a-f]{64}", container):
    sys.exit("Expected a disposable Docker container ID")

root = Path(__file__).resolve().parents[1]
fixtures = root / "crates/replicator-cli/tests/fixtures"
schema = root / "crates/replicator-cli/src/metadata"
source = "defnex_upgrade_test"
restored = "defnex_restore_test"


def docker(*args, data=b""):
    return subprocess.run(
        ["docker", "exec", "-i", container, *args], input=data,
        stdout=subprocess.PIPE, check=True,
    ).stdout


def sql(db, query):
    return docker(
        "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "defnex", "-d", db,
        data=query.encode(),
    ).decode().strip()


endpoint = subprocess.check_output(
    ["docker", "port", container, "5432/tcp"], text=True
).strip()
if not re.fullmatch(r"127\.0\.0\.1:[0-9]+", endpoint):
    sys.exit("The disposable cluster must publish a single loopback port")


base = {k: v for k, v in os.environ.items() if not k.startswith("DEFNEX_ARCHIVE_S3_")}
external = {}


def metadata(db, *args):
    settings = dict(base, **external, DEFNEX_METADATA_HOST="127.0.0.1",
                    DEFNEX_METADATA_PORT=endpoint.split(":")[1],
                    DEFNEX_METADATA_USER="defnex", DEFNEX_METADATA_DATABASE=db,
                    DEFNEX_METADATA_TLS="false")
    return json.loads(subprocess.check_output([binary, "metadata", *args], env=settings))


# Create new databases only. Existing names cause a hard failure.
for database in (source, restored):
    docker("createdb", "-U", "postgres", "-O", "defnex", database)
v2 = "\n".join((schema / name).read_text() for name in ("001.sql", "002.sql", "logs.sql"))
cursor = (fixtures / "orders-v1.json").read_text().strip()
sql(source, f"""
CREATE SCHEMA defnex;
CREATE TABLE defnex.schema_migrations (
  version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now()
);
{v2}
INSERT INTO defnex.schema_migrations(version) VALUES (2);
INSERT INTO defnex.pipelines(pipeline_id) VALUES ('orders');
INSERT INTO defnex.checkpoints(pipeline_id,batch_seq,payload) VALUES ('orders',17,$cp${cursor}$cp$);
INSERT INTO defnex.pipeline_runs(pipeline_id,source_engine,target_engine,state,started_at,finished_at)
SELECT 'orders','postgres','postgres','stopped',now()-interval '101 days',now()-interval '100 days'
FROM generate_series(1,2);
INSERT INTO defnex.audit_events(recorded_at,payload)
VALUES (now()-interval '100 days','{{"type":"defnex.audit","action":"fixture.read"}}');
""")
expected = {"audit_events": 1, "runs": 1}
assert metadata(source, "retention", "preview") == expected
assert metadata(source, "retention", "tick") == {"skipped": True}
store = os.environ.get("DEFNEX_TEST_S3_ENDPOINT")
if store:
    if not re.fullmatch(r"127\.0\.0\.1:[0-9]+", store):
        sys.exit("Expected a disposable loopback S3 service")
    bucket = "archive-" + uuid.uuid4().hex
    connection = http.client.HTTPConnection(store, timeout=10)
    connection.request("PUT", "/" + bucket, body=b"")
    reply = connection.getresponse()
    assert reply.status in (200, 201, 204)
    reply.read()
    external.update(DEFNEX_ARCHIVE_S3_ENDPOINT="http://" + store, DEFNEX_ARCHIVE_S3_BUCKET=bucket,
                    DEFNEX_ARCHIVE_S3_ALLOW_HTTP="true", DEFNEX_ARCHIVE_S3_ACCESS_KEY_ID="test",
                    DEFNEX_ARCHIVE_S3_SECRET_ACCESS_KEY="test-secret")
metadata(source, "retention", "configure", "--expected-version", "1", "--enabled", "true")
tick = metadata(source, "retention", "tick")
assert tick.get("local", tick) == expected
assert metadata(source, "retention", "tick") == {"skipped": True}
if store:
    assert tick["external"]["objects"] == tick["external"]["records"] == 2
    receipts = metadata(source, "retention", "objects")
    assert {r["kind"] for r in receipts} == {"audit", "runs"}
    for item in receipts:
        connection.request("GET", "/" + bucket + "/" + item["object_key"])
        reply = connection.getresponse()
        compressed = reply.read()
        assert reply.status == 200 and len(compressed) == item["compressed_bytes"]
        assert hashlib.sha256(compressed).hexdigest() == item["sha256"]
        record, = map(json.loads, gzip.decompress(compressed).splitlines())
        assert record["format"] == "defnex.logs.v1" and record["kind"] == item["kind"]
        if item["kind"] == "audit":
            assert json.loads(record["record"]["payload"])["action"] == "fixture.read"
        else:
            assert record["record"]["pipeline_id"] == "orders"
            assert [e["event"] for e in record["events"]] == ["starting", "stopped"]
    connection.close()

metadata(source, "retention", "cleanup", "hold", "--expected-version", "1",
         "--scope", "job", "--job", "orders", "--case-ref", "RESTORE-1")
# Only this small fixture passes through process memory. No dumps or credentials are logged.
backup = docker("pg_dump", "-U", "defnex", "-Fc", "-n", "defnex", "-d", source)
docker("pg_restore", "-U", "defnex", "-d", restored, "--exit-on-error", "--single-transaction",
       "--no-owner", "--no-privileges", data=backup)
for table in ("governance_policy", "pending_approvals", "schema_migrations", "retention_policy", "audit_events", "audit_events_archive",
              "pipeline_runs", "pipeline_runs_archive", "checkpoints", "worker_logs_archive",
              "s3_archive_batches", "s3_archive_items", "s3_archive_schedule",
              "cleanup_policy", "archive_holds", "cleanup_candidates"):
    query = f"SELECT to_jsonb(t) FROM defnex.{table} t ORDER BY 1"
    assert sql(source, query) == sql(restored, query), table
assert metadata(restored, "checkpoint", "--job", "orders") == json.loads(cursor)
assert len(metadata(restored, "history", "--job", "orders", "--archive")) == 1
assert [e["event"] for e in metadata(restored, "logs", "--archive")] == ["stopped", "starting"]
assert metadata(restored, "retention", "status")["policy"]["version"] == 2
assert metadata(restored, "retention", "cleanup", "status")["holds"][0]["case_ref"] == "RESTORE-1"
if store:
    assert metadata(restored, "retention", "export", "--expected-version", "2")["records"] == 0
    for item in receipts:
        assert metadata(restored, "retention", "verify", "--batch-id", str(item["batch_id"]))["verified"]
    print("S3 gzip records, worker timeline and restored receipts verified")
print("Metadata upgrade and restore passed with the original checkpoint, policy and archived logs")
