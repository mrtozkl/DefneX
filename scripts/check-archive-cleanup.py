"""Exercise PostgreSQL-only cleanup against a disposable cluster and loopback S3 fixture."""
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

database = "defnex_cleanup_" + uuid.uuid4().hex
docker = ["docker", "exec", "-i", container]
subprocess.run([*docker, "createdb", "-U", "postgres", "-O", "defnex", database], check=True)


def sql(query):
    return subprocess.check_output(
        [*docker, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "defnex", "-d", database],
        input=query.encode(), timeout=30,
    ).decode().strip()


class Storage(BaseHTTPRequestHandler):
    objects = {}
    requests = []
    fault = None
    before_reply = None

    def log_message(self, *_):
        pass

    def reply(self, status, body=b""):
        self.requests.append((self.command, self.path))
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_PUT(self):
        if self.headers.get("If-None-Match") != "*" or self.path in self.objects:
            return self.reply(412)
        self.objects[self.path] = self.rfile.read(int(self.headers["Content-Length"]))
        self.reply(200)

    def do_GET(self):
        if self.path not in self.objects or self.fault == "missing":
            return self.reply(404)
        body = self.objects[self.path]
        if self.fault == "corrupt":
            body = body[:-1] + bytes([body[-1] ^ 1])
        if Storage.before_reply is not None:
            callback, Storage.before_reply = Storage.before_reply, None
            callback()
        self.reply(200, body)

    def do_DELETE(self):
        self.reply(403)


def exercise(port):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("DEFNEX_METADATA_", "DEFNEX_ARCHIVE_S3_"))}
    env.update(DEFNEX_METADATA_HOST="127.0.0.1", DEFNEX_METADATA_PORT=endpoint.split(":")[1],
               DEFNEX_METADATA_USER="defnex", DEFNEX_METADATA_DATABASE=database,
               DEFNEX_METADATA_PASSWORD=os.environ["DEFNEX_METADATA_PASSWORD"], DEFNEX_METADATA_TLS="false",
               DEFNEX_ARCHIVE_S3_ENDPOINT=f"http://127.0.0.1:{port}", DEFNEX_ARCHIVE_S3_ALLOW_HTTP="true",
               DEFNEX_ARCHIVE_S3_BUCKET="ci-cleanup", DEFNEX_ARCHIVE_S3_ACCESS_KEY_ID="fixture-id",
               DEFNEX_ARCHIVE_S3_SECRET_ACCESS_KEY="fixture-secret")
    cmd = [binary, "metadata"]
    subprocess.run([*cmd, "init"], env=env, check=True)

    def retention(*args, fail=False):
        result = subprocess.run([*cmd, "retention", *map(str, args)], env=env, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE if fail else None, timeout=90)
        if fail:
            assert result.returncode != 0, args
            assert b"fixture-secret" not in result.stderr
            return
        result.check_returncode()
        return json.loads(result.stdout)

    def cleanup(*args, **kwargs):
        return retention("cleanup", *args, **kwargs)

    def hold(version, scope, *extra):
        case = f"CASE-{version}"
        status = cleanup("hold", "--expected-version", version, "--scope", scope, "--case-ref", case, *extra)
        assert status["version"] == version + 1
        return next(h["id"] for h in status["holds"] if h["case_ref"] == case)

    def release(version, hold_id):
        status = cleanup("release", "--expected-version", version, "--id", hold_id)
        assert status["version"] == version + 1 and all(h["id"] != hold_id for h in status["holds"])

    def run(version, preview, fail=False):
        return cleanup("run", "--expected-version", version, "--batch-id", preview["batch_id"],
                       "--records", preview["records"], "--confirm", fail=fail)

    # Each object spans two pipelines. The audit object also includes a recent archive row.
    sql("""
        INSERT INTO defnex.pipelines(pipeline_id) VALUES ('orders'),('inventory');
        INSERT INTO defnex.checkpoints(pipeline_id,batch_seq,payload) VALUES ('orders',7,'fixture-cursor');
        INSERT INTO defnex.pipeline_runs(pipeline_id,source_engine,target_engine,state,started_at,finished_at)
        SELECT pipeline_id,'postgres','postgres','stopped',now()-interval '210 days',now()-interval '200 days'
        FROM defnex.pipelines CROSS JOIN generate_series(1,2);
        INSERT INTO defnex.audit_events(recorded_at,payload)
        SELECT now()-interval '200 days',json_build_object('type','defnex.audit','job_id',job,'action',action)::text
        FROM (VALUES ('orders','orders.old'),('inventory','inventory.old'),('inventory','recent')) v(job,action);
    """)
    version = ["--expected-version", 1]
    assert retention("archive", *version) == {"audit_events": 3, "runs": 2}
    sql("""
        UPDATE defnex.audit_events_archive SET archived_at=now()-interval '150 days'
        WHERE payload::json->>'action' != 'recent';
        UPDATE defnex.pipeline_runs_archive SET archived_at=now()-interval '150 days';
    """)
    assert retention("export", *version)["records"] == 5
    original = Storage.objects.copy()
    after_export = len(Storage.requests)
    live_runs = sql("SELECT run_id FROM defnex.pipeline_runs ORDER BY run_id")
    assert len(original) == 2 and len(live_runs.splitlines()) == 2
    # An old row without a matching receipt must survive even after partial cleanup.
    sql("""
        INSERT INTO defnex.audit_events_archive(event_id,recorded_at,archived_at,payload)
        VALUES (90001,now()-interval '200 days',now()-interval '150 days',
                '{"type":"defnex.audit","action":"unexported"}');
    """)
    initial = cleanup("status")
    assert not initial["enabled"] and initial["version"] == 1 and initial["days"] == 90
    first = cleanup("preview")
    assert (first["eligible"], first["held"]) == (4, 0), first
    assert cleanup("preview", "--days", 365)["eligible"] == 0
    env["DEFNEX_ARCHIVE_S3_PREFIX"] = "new-destination"
    assert cleanup("preview")["eligible"] == 0
    run(1, first, fail=True)
    del env["DEFNEX_ARCHIVE_S3_PREFIX"]
    cleanup("configure", *version, "--days", 0, "--enabled", "false", fail=True)
    cleanup("configure", *version, "--days", 90, "--enabled", "true", fail=True)
    cleanup("run", *version, "--batch-id", first["batch_id"], "--records", first["records"], fail=True)
    # Commit a new hold while the S3 GET is in flight. A valid response cannot
    # authorize deletion under a stale policy, even if the preview was correct.
    concurrent = []
    Storage.before_reply = lambda: concurrent.append(hold(1, "all"))
    run(1, first, fail=True)
    all_hold, = concurrent
    run(1, first, fail=True)
    cleanup("configure", *version, "--days", 1, "--enabled", "false", fail=True)
    cleanup("release", *version, "--id", all_hold, fail=True)
    blocked = cleanup("preview")
    assert (blocked["eligible"], blocked["held"], blocked["records"]) == (0, 4, 0), blocked
    release(2, all_hold)
    runs_hold = hold(3, "runs")
    job_hold = hold(4, "job", "--job", "orders")
    # A workspace change or a read can mention the pipeline without a top-level job_id.
    for details in ({"target": {"job_id": "orders"}}, {"resources": {"pipelines": ["orders"]}},
                    {"changes": [{"resource": "pipeline", "id": "orders"}]}):
        payload = json.dumps({"type": "defnex.audit", **details})
        assert sql(f"""
            BEGIN;
            UPDATE defnex.audit_events_archive SET payload='{payload}'
            WHERE payload::json->>'action'='orders.old';
            SELECT count(*) FROM defnex.cleanup_candidates WHERE held AND kind='audit';
            ROLLBACK;
        """) == "1"
    preview = cleanup("preview")
    assert (preview["kind"], preview["eligible"], preview["held"], preview["records"]) == ("audit", 1, 3, 1), preview
    run(5, dict(preview, records=2), fail=True)

    # Cleanup must perform a fresh GET. A previously successful PUT is insufficient.
    for fault in ("missing", "corrupt"):
        Storage.fault = fault
        start = len(Storage.requests)
        run(5, preview, fail=True)
        assert any(method == "GET" for method, _ in Storage.requests[start:]), fault
        assert any(r["batch_id"] == preview["batch_id"] and r["verification_failed_at"]
                   for r in retention("objects")), fault
        assert sql("SELECT count(*) FROM defnex.audit_events_archive") == "4"
        Storage.fault = None
        assert retention("verify", "--batch-id", preview["batch_id"])["verified"]

    # A correct object must also contain the exact current PostgreSQL row.
    sql("UPDATE defnex.audit_events_archive SET payload=replace(payload,'inventory.old','changed')")
    run(5, preview, fail=True)
    assert sql("SELECT count(*) FROM defnex.audit_events_archive") == "4"
    sql("UPDATE defnex.audit_events_archive SET payload=replace(payload,'changed','inventory.old')")
    assert retention("verify", "--batch-id", preview["batch_id"])["verified"]
    # Active audit protection must still allow the verified cleanup path.
    subprocess.run([*cmd, "siem", "enable"], env={**env, "DEFNEX_SIEM_URL": "https://127.0.0.1:1/audit"},
                   check=True, capture_output=True, timeout=30)
    # Reject the success journal entry after DELETE. Both changes must roll back.
    sql("""ALTER TABLE defnex.audit_events ADD CONSTRAINT reject_success CHECK (
        payload::json->>'action' <> 'cleanup.run' OR payload::json->>'outcome' <> 'success'
    ) NOT VALID""")
    run(5, preview, fail=True)
    assert sql("SELECT count(*) FROM defnex.audit_events_archive") == "4"
    assert cleanup("status")["last_error"]
    sql("ALTER TABLE defnex.audit_events DROP CONSTRAINT reject_success")
    start = len(Storage.requests)
    assert run(5, preview)["deleted"] == 1
    assert Storage.requests[start:] and all(method == "GET" for method, _ in Storage.requests[start:])
    run(5, preview, fail=True)
    release(6, runs_hold)
    preview = cleanup("preview")
    assert preview["kind"] == "runs" and preview["records"] == 1
    assert run(7, preview)["deleted"] == 1
    assert sql("SELECT pipeline_id FROM defnex.pipeline_runs_archive") == "orders"
    actions = sql("SELECT payload::json->>'action' FROM defnex.audit_events_archive")
    assert set(actions.splitlines()) == {"orders.old", "recent", "unexported"}
    assert retention("status")["external"]["pending_audit"] == 1
    assert Storage.objects == original
    assert all(method == "GET" for method, _ in Storage.requests[after_export:])

    # The new audit hold covers future exports too. The scheduled run can remove
    # the remaining run from the same object after the job-specific hold is released.
    hold(8, "audit")
    release(9, job_hold)
    retention("configure", *version, "--enabled", "true")
    enabled = cleanup("configure", "--expected-version", 10, "--enabled", "true", "--days", 90)
    assert enabled["enabled"] and enabled["version"] == 11 and enabled["destination_matches"]
    retention("tick")
    assert cleanup("status")["last_deleted"] == 1
    assert sql("SELECT count(*) FROM defnex.pipeline_runs_archive") == "0"
    assert sql("SELECT count(*) FROM defnex.audit_events_archive") == "3"
    assert sql("SELECT run_id FROM defnex.pipeline_runs ORDER BY run_id") == live_runs
    assert sql("SELECT payload FROM defnex.checkpoints WHERE pipeline_id='orders'") == "fixture-cursor"
    assert all(Storage.objects[key] == body for key, body in original.items())
    assert all(method != "DELETE" for method, _ in Storage.requests)
    assert cleanup("status")["version"] == 12
    assert retention("tick") == {"skipped": True}
    env["DEFNEX_ARCHIVE_S3_PREFIX"] = "unapproved"
    assert not cleanup("status")["destination_matches"]
    cleanup("preview", fail=True)
    cleanup("configure", "--expected-version", 12, "--enabled", "true", "--days", 90, fail=True)
    del env["DEFNEX_ARCHIVE_S3_PREFIX"]
    app_env = {k: v for k, v in env.items() if not k.startswith("DEFNEX_ARCHIVE_S3_")}
    env.clear()
    env.update(app_env)
    hold(12, "all")
    disabled = retention("configure", "--expected-version", 2, "--enabled", "false")["cleanup"]
    assert not disabled["enabled"] and disabled["next_run_at"] is None and disabled["version"] == 14
    assert len(disabled["holds"]) == 2
    assert sql("SELECT count(*) FROM defnex.archive_holds WHERE released_by='cli'") == "3"


with ThreadingHTTPServer(("127.0.0.1", 0), Storage) as server:
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        exercise(server.server_port)
    finally:
        server.shutdown()
        thread.join()
print("Archive cleanup, remote verification, overlapping holds and scheduler checks passed")
