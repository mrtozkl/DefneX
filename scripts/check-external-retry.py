"""Exercise lost S3 responses and later integrity checks in the disposable CI cluster."""
import gzip
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import subprocess
import sys
import threading
import uuid


if os.environ.get("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 3 or not __debug__:
    sys.exit("Requires a disposable container ID, a DefneX executable and assertions enabled")
container, binary = sys.argv[1:]
if not re.fullmatch("[0-9a-f]{64}", container):
    sys.exit("Expected a disposable Docker container ID")
endpoint = subprocess.check_output(["docker", "port", container, "5432/tcp"], text=True).strip()
if not re.fullmatch(r"127\.0\.0\.1:[0-9]+", endpoint):
    sys.exit("The test cluster must publish a single loopback port")

database = "defnex_retry_" + uuid.uuid4().hex
docker = ["docker", "exec", "-i", container]
subprocess.run([*docker, "createdb", "-U", "postgres", "-O", "defnex", database], check=True)
objects, puts, gets = {}, [], []


class Storage(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, status, body=b""):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_PUT(self):
        if self.headers.get("If-None-Match") != "*" or self.headers.get("Content-Type") != "application/gzip":
            return self.reply(400)
        body = self.rfile.read(int(self.headers["Content-Length"]))
        puts.append((self.path, body))
        if self.path in objects:
            return self.reply(412)
        objects[self.path] = body
        if "/audit/" in self.path:
            # Accept the object, then drop the connection before sending a status.
            self.close_connection = True
            return
        self.reply(200)

    def do_GET(self):
        gets.append(self.path)
        if self.path not in objects:
            return self.reply(404)
        self.reply(200, objects[self.path])


def exercise(port):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("DEFNEX_METADATA_", "DEFNEX_ARCHIVE_S3_"))}
    env.update(DEFNEX_METADATA_HOST="127.0.0.1", DEFNEX_METADATA_PORT=endpoint.split(":")[1],
               DEFNEX_METADATA_USER="defnex", DEFNEX_METADATA_DATABASE=database,
               DEFNEX_METADATA_PASSWORD=os.environ["DEFNEX_METADATA_PASSWORD"], DEFNEX_METADATA_TLS="false",
               DEFNEX_ARCHIVE_S3_ENDPOINT=f"http://127.0.0.1:{port}", DEFNEX_ARCHIVE_S3_ALLOW_HTTP="true",
               DEFNEX_ARCHIVE_S3_BUCKET="ci-archive", DEFNEX_ARCHIVE_S3_ACCESS_KEY_ID="fixture-id",
               DEFNEX_ARCHIVE_S3_SECRET_ACCESS_KEY="fixture-secret")
    cmd = [binary, "metadata"]
    subprocess.run([*cmd, "init"], env=env, check=True)
    psql = [*docker, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "defnex", "-d", database]
    subprocess.run(psql, check=True, input=b"""
        INSERT INTO defnex.pipelines(pipeline_id) VALUES ('orders');
        INSERT INTO defnex.pipeline_runs(pipeline_id,source_engine,target_engine,state,started_at,finished_at)
        SELECT 'orders','postgres','postgres','stopped',now()-interval '101 days',now()-interval '100 days'
        FROM generate_series(1,2);
        INSERT INTO defnex.audit_events(recorded_at,payload)
        VALUES (now()-interval '100 days','{"type":"defnex.audit","action":"fixture.read"}');
    """)

    def retention(*args, fail=False):
        # Every call starts a new process, so retries must use the durable receipt.
        result = subprocess.run([*cmd, "retention", *args], env=env, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE if fail else None, timeout=90)
        if fail:
            assert result.returncode != 0, args
            assert b"fixture-secret" not in result.stderr
            return
        result.check_returncode()
        return json.loads(result.stdout)

    version = ["--expected-version", "1"]
    assert retention("archive", *version) == {"audit_events": 1, "runs": 1}
    retention("export", *version, fail=True)
    rows = {r["kind"]: r for r in retention("objects")}
    assert rows["runs"]["verified_at"] and rows["audit"]["verified_at"] is None
    audit = rows["audit"]
    key = "/ci-archive/" + audit["object_key"]
    original = objects[key]
    pending = b"SELECT encode(pending_gzip,'hex') FROM defnex.s3_archive_batches WHERE pending_gzip IS NOT NULL"
    assert subprocess.check_output(psql, input=pending).strip() == original.hex().encode()
    assert len(original) == audit["compressed_bytes"]
    assert hashlib.sha256(original).hexdigest() == audit["sha256"]
    assert json.loads(gzip.decompress(original))["kind"] == "audit"
    assert retention("status")["external"]["last_error"]
    assert retention("export", *version)["objects"] == 1
    assert not subprocess.check_output(psql, input=pending).strip()
    assert len(puts) == 3 and puts.count((key, original)) == 2 and gets.count(key) == 1
    receipts = retention("objects")
    assert len(receipts) == 2 and all(r["verified_at"] for r in receipts)
    assert not retention("status")["external"]["last_error"]

    # Same length, wrong digest. An empty export must not erase the failed check.
    verify = ["verify", "--batch-id", str(audit["batch_id"])]
    objects[key] = original[:-1] + bytes([original[-1] ^ 1])
    retention(*verify, fail=True)
    assert retention("status")["external"]["last_error"]
    assert retention("export", *version)["objects"] == 0
    assert retention("status")["external"]["last_error"]
    assert any(r["batch_id"] == audit["batch_id"] and r["verification_failed_at"]
               for r in retention("objects"))
    objects[key] = original
    assert retention(*verify)["verified"]
    assert not retention("status")["external"]["last_error"]
    assert all(r["verification_failed_at"] is None for r in retention("objects"))
    assert len(puts) == 3

    # A different prefix backfills the archive independently. A scheduled retry
    # must wait until due, then resume the exact bytes even after a key rotation.
    env["DEFNEX_ARCHIVE_S3_PREFIX"] = "second-destination"
    changed = retention("configure", *version, "--enabled", "true")
    assert changed["external"]["pending_audit"] == changed["external"]["pending_runs"] == 1
    retention("tick", fail=True)
    status = retention("status")["external"]
    assert status["next_retry_at"] and status["pending_runs"] == 0 and status["pending_audit"] == 1
    assert retention("tick") == {"skipped": True}
    env["DEFNEX_ARCHIVE_S3_SECRET_ACCESS_KEY"] = "rotated-fixture-secret"
    subprocess.run(psql, check=True, input=b"""
        UPDATE defnex.s3_archive_schedule SET next_run_at=now()-interval '1 minute' WHERE failures>0
    """)
    assert retention("tick")["external"]["records"] == 1
    complete = retention("status")["external"]
    assert not complete["last_error"] and not complete["next_retry_at"]
    assert complete["verified_records"] == 2 and len(objects) == 4


with ThreadingHTTPServer(("127.0.0.1", 0), Storage) as server:
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        exercise(server.server_port)
    finally:
        server.shutdown()
        thread.join()
print("External retry, independent run export and persistent verification alerts passed")
