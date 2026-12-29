"""Exercise native backup, verified multipart recovery and refusal paths on disposable services."""
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import socket
import sys
import tempfile
import time
import uuid


if os.environ.get("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 3 or not __debug__:
    sys.exit("Requires disposable PostgreSQL, S3, a DefneX executable and assertions enabled")
container, binary = sys.argv[1:]
if not re.fullmatch("[0-9a-f]{64}", container):
    sys.exit("Expected a disposable Docker container ID")
endpoint = subprocess.check_output(["docker", "port", container, "5432/tcp"], text=True).strip()
s3 = os.environ["DEFNEX_TEST_S3_ENDPOINT"]
if not all(re.fullmatch(r"127\.0\.0\.1:[0-9]+", host) for host in (s3, endpoint)):
    sys.exit("Tests must use disposable loopback services")
base = {k: v for k, v in os.environ.items() if not k.startswith(
    ("DEFNEX_METADATA_", "DEFNEX_ARCHIVE_S3_", "DEFNEX_BACKUP_S3_", "DEFNEX_RECOVERY_"))}
test_key = "backup-fixture-" + uuid.uuid4().hex
bucket = "backup-" + uuid.uuid4().hex
source = "source_" + uuid.uuid4().hex
target = "restore_" + uuid.uuid4().hex
password = os.environ["DEFNEX_METADATA_PASSWORD"]
storage = dict(DEFNEX_BACKUP_S3_ENDPOINT="http://" + s3, DEFNEX_BACKUP_S3_ALLOW_HTTP="true",
               DEFNEX_BACKUP_S3_BUCKET=bucket, DEFNEX_BACKUP_S3_ACCESS_KEY_ID="test",
               DEFNEX_BACKUP_S3_SECRET_ACCESS_KEY=test_key)


def docker(*args, data=b""):
    return subprocess.check_output(["docker", "exec", "-i", container, *args], input=data, timeout=90)


def sql(db, query):
    return docker("psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "defnex", "-d", db,
                  data=query.encode()).decode().strip()


def settings(db, backup=True):
    env = base.copy()
    env["DEFNEX_SIEM_URL"] = "https://127.0.0.1:1/events"
    if db:
        env.update(DEFNEX_METADATA_HOST="127.0.0.1", DEFNEX_METADATA_PORT=endpoint.split(":")[1],
                   DEFNEX_METADATA_DATABASE=db, DEFNEX_METADATA_PASSWORD=password, DEFNEX_METADATA_TLS="false")
    if backup:
        env.update(storage)
    else:
        env.update({k.replace("_BACKUP_", "_ARCHIVE_"): v for k, v in storage.items()})
    # Unrelated libpq environment must not redirect tools to another server.
    env.update(PGHOST="invalid.invalid", PGDATABASE="wrong", PGPORT="1")
    return env


def cli(db, *args, fail=False, backup=True):
    env = settings(db, backup)
    result = subprocess.run([binary, "metadata", *args], env=env, capture_output=True, timeout=180)
    assert not any(secret.encode() in result.stdout + result.stderr for secret in (password, test_key))
    if fail:
        assert result.returncode != 0, args
        return
    if result.returncode:
        sys.exit(result.stderr.decode(errors="replace"))
    if args != ("init",):
        return json.loads(result.stdout)


def request(method, key, body=None):
    conn = http.client.HTTPConnection(s3, timeout=30)
    try:
        conn.request(method, "/" + bucket + key, body=body)
        response = conn.getresponse()
        assert response.status in (200, 201, 204), response.status
        return response.read()
    finally:
        conn.close()


request("PUT", "", b"")
for db in (source, target):
    docker("createdb", "-U", "postgres", "-O", "defnex", db)
cli(source, "init")
cli(source, "backup", "watch", "--interval-minutes", "0", fail=True)
# An immediate scheduled backup should complete before the interval elapses.
with tempfile.TemporaryFile() as output:
    proc = subprocess.Popen([binary, "metadata", "backup", "watch", "--interval-minutes", "1"],
                            stdout=output, env=settings(source))
    try:
        for _ in range(120):
            assert proc.poll() is None
            if os.fstat(output.fileno()).st_size:
                break
            time.sleep(0.5)
        output.seek(0)
        first = json.loads(output.readline())
        assert first["verified"] and first["parts"] == 1
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.wait(timeout=10)
assert cli(None, "backup", "verify", "--id", first["id"]) == first


def console_test():
    # Keep the UI independent of both object-store and recovery credentials.
    recovery = "console_" + uuid.uuid4().hex
    docker("createdb", "-U", "postgres", "-O", "defnex", recovery)
    auth = {k: v for k, v in settings(source).items() if not k.startswith("DEFNEX_BACKUP_")}
    auth.update(DEFNEX_UI_USER="admin", DEFNEX_UI_ROLES='{"local:admin":"admin"}', DEFNEX_UI_PASSWORD=uuid.uuid4().hex)
    worker = settings(source)
    worker.update({k.replace("DEFNEX_METADATA_", "DEFNEX_RECOVERY_"): v for k, v in settings(recovery).items()
                   if k.startswith("DEFNEX_METADATA_")})
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    cookie = ""

    def api(path="", data=None, expected=200):
        nonlocal cookie
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
        try:
            conn.request("POST" if data else "GET", path if path.startswith("/api") else "/api/backups" + path,
                         json.dumps(data) if data else None, {"Content-Type": "application/json", "Cookie": cookie})
            response = conn.getresponse()
            if response.getheader("set-cookie"):
                cookie = response.getheader("set-cookie").split(";")[0]
            body = response.read()
            assert response.status == expected, (path, response.status, body[:200])
            return json.loads(body)
        finally:
            conn.close()

    def await_state(predicate):
        for _ in range(100):
            state = api()
            if predicate(state):
                return state
            time.sleep(0.35)
        raise TimeoutError("Agent state timeout")

    with tempfile.TemporaryDirectory() as directory:
        exe = str(Path(binary).resolve())
        ui = subprocess.Popen([exe, "ui", "--config", "ws.toml", "--auth-enabled",
                               "--bind", f"127.0.0.1:{port}"], cwd=directory, env=auth, stderr=subprocess.DEVNULL)
        agent = subprocess.Popen([exe, "metadata", "backup", "serve"], env=worker)
        try:
            for _ in range(80):
                try:
                    api("/api/auth/login", {"provider": "local", "username": "admin", "password": auth["DEFNEX_UI_PASSWORD"]})
                    break
                except ConnectionRefusedError:
                    time.sleep(0.25)
            current = await_state(lambda s: s["online"])
            assert current["recovery_db"] == recovery
            selected = None
            for action in ("run", "verify", "restore"):
                data = {"version": current["version"]}
                if selected:
                    data["backup_id"] = selected
                if action == "restore":
                    api("/restore", dict(data, confirm_database=source), 409)
                    data["confirm_database"] = recovery
                job = api("/" + action, data, 202)["job_id"]
                api("/" + action, data, 409)
                current = await_state(lambda s: s["jobs"][0]["id"] == job and s["jobs"][0]["finished_at"])
                last = current["jobs"][0]
                assert last["state"] == "succeeded" and last["actor"] == "local:admin", last
                selected = last["backup_id"]
            assert sql(recovery, "SELECT count(*) FROM defnex.backup_jobs WHERE state IN ('queued','running')") == "0"
            assert sql(recovery, "SELECT last_seen IS NULL FROM defnex.backup_agent") == "t"
        finally:
            for child in (agent, ui):
                child.terminate()
                child.wait(timeout=10)
    print("Authenticated console queued backup, verification and isolated recovery. Duplicate requests rejected.")


console_test()
cursor = (Path(__file__).resolve().parents[1] / "crates/replicator-cli/tests/fixtures/orders-v1.json").read_text().strip()
sql(source, f"""
INSERT INTO defnex.ui_sessions(session_id,provider,username,expires_at) VALUES(repeat('a',64),'local','fixture',now()+interval '1 hour');
INSERT INTO defnex.login_windows(bucket,until_at,attempts) VALUES('fixture',now()+interval '1 minute',1);
INSERT INTO defnex.workspace_versions(version,actor,workspace)
    VALUES(999999,'test','{{"databases":{{}},"jobs":[]}}'::jsonb);
INSERT INTO defnex.reconcile_reports(pipeline_id,workspace_version,mapping_no,page_size,summary,fingerprint,state)
    VALUES('orders',999999,1,10,'{{}}'::jsonb,decode(repeat('a',64),'hex'),'review');
INSERT INTO defnex.job_schedules(job_id,workspace_version,next_run,every_minutes,outcome)
    VALUES('orders',999999,now()+interval '1 hour',60,'scheduled');
INSERT INTO defnex.pipelines(pipeline_id) VALUES ('orders');
INSERT INTO defnex.checkpoints(pipeline_id,batch_seq,payload) VALUES ('orders',17,$cp${cursor}$cp$);
INSERT INTO defnex.audit_events(payload)
SELECT json_build_object('type','defnex.audit','action','backup.test','sample',
                         string_agg(gen_random_uuid()::text, ''))::text
FROM generate_series(1,520000) n GROUP BY n/5000;
""")
cli(source, "retention", "configure", "--expected-version", "1", "--enabled", "true")
cli(source, "retention", "cleanup", "hold", "--expected-version", "1", "--scope", "job",
    "--job", "orders", "--case-ref", "BACKUP-1")
cli(source, "retention", "cleanup", "configure", "--expected-version", "2",
    "--enabled", "true", "--days", "100", backup=False)
cli(source, "backup", "run", backup=False, fail=True)
capture = cli(source, "siem", "enable")
assert not capture["paused"] and capture["pending"] > 0
fingerprint = "SELECT count(*),md5(string_agg(payload, '' ORDER BY event_id)) FROM defnex.audit_events"
expected_events = sql(source, fingerprint)
sql(source, """UPDATE defnex.governance_policy SET dual_approval=true,required_masks=ARRAY['email'];
               INSERT INTO defnex.pending_approvals(operation,resource,revision,requested_by)
               VALUES ('rollback','fixture','test','local:operator');""")
receipt = cli(source, "backup", "run")
assert receipt["verified"] and receipt["parts"] > 1 and receipt["schema_version"] == 12
identifier = receipt["id"]
assert re.fullmatch("[0-9a-f]{64}", identifier)
verify = ("backup", "verify", "--id", identifier)
assert cli(None, *verify) == receipt
restore = ("backup", "restore", "--id", identifier, "--confirm-empty-database")
cli(target, *restore, source, fail=True)
cli(source, *restore, source, fail=True)
assert cli(source, "retention", "cleanup", "status", backup=False)["enabled"]
cli(None, "backup", "verify", "--id", "../manifest", fail=True)

# Damage only a part in the fresh fixture bucket. No target schema may be created.
raw = request("GET", "/defnex/backups/manifests/" + identifier + ".json")
assert hashlib.sha256(raw).hexdigest() == identifier
manifest = json.loads(raw)
part = "/defnex/backups/" + manifest["run"] + "/" + manifest["parts"][-1] + ".part"
original = request("GET", part)
request("PUT", part, original[:-1] + bytes([original[-1] ^ 1]))
cli(None, *verify, fail=True)
cli(target, *restore, target, fail=True)
assert sql(target, "SELECT to_regnamespace('defnex') IS NULL") == "t"
request("PUT", part, original)

result = cli(target, *restore, target)
assert result["restored"] and not result["schedules_enabled"]
assert sql(target, fingerprint) == expected_events
assert sql(target, "SELECT state FROM defnex.reconcile_reports WHERE pipeline_id='orders'") == "expired"
restored = cli(target, "siem", "status")
assert sql(target, "SELECT dual_approval,required_masks[1] FROM defnex.governance_policy") == "t|email"
assert sql(target, "SELECT count(*) FROM defnex.pending_approvals") == "0"
assert restored["paused"] and restored["pending"] == capture["pending"]
assert restored["stream_id"] == capture["stream_id"] and cli(target, "siem", "verify")["verified"]
cli(target, *restore, target, fail=True)
assert cli(target, "checkpoint", "--job", "orders") == json.loads(cursor)
assert sql(target, "SELECT next_run IS NULL AND outcome='paused' FROM defnex.job_schedules WHERE job_id='orders'") == "t"
for table in ("ui_sessions","login_windows"):
    assert sql(target, f"SELECT count(*) FROM defnex.{table}") == "0"
state = cli(target, "retention", "status")
assert not state["policy"]["enabled"] and not state["cleanup"]["enabled"]
assert state["cleanup"]["days"] == 100 and state["cleanup"]["holds"][0]["case_ref"] == "BACKUP-1"
assert cli(target, "retention", "tick") == {"skipped": True}
assert cli(source, "siem", "status")["paused"] is False

# Restore each supported earlier schema using a custom-format dump.
for version in (5, 6, 7, 8, 9, 10, 11):
    legacy, upgraded = ("db_" + uuid.uuid4().hex for _ in range(2))
    for db in (legacy, upgraded):
        docker("createdb", "-U", "postgres", "-O", "defnex", db)
    cli(legacy, "init")
    sql(legacy, "DROP TABLE defnex.governance_policy, defnex.pending_approvals; DELETE FROM defnex.schema_migrations WHERE version=12;")
    if version < 11:
        sql(legacy, "DROP TABLE defnex.pending_deliveries, defnex.catalog_contracts; DELETE FROM defnex.schema_migrations WHERE version=11;")
    if version < 10:
        sql(legacy, "DROP TABLE defnex.reconcile_reports; DELETE FROM defnex.schema_migrations WHERE version=10;")
    if version < 9:
        sql(legacy, "DROP TABLE defnex.job_schedules, defnex.schema_baselines; DELETE FROM defnex.schema_migrations WHERE version=9;")
    if version < 8:
        sql(legacy, """DROP FUNCTION defnex.audit_worker(), defnex.protect_audit(), defnex.queue_audit(),
                 defnex.internal_audit(text,text,text,jsonb,boolean) CASCADE;
                 DROP TABLE defnex.siem_state, defnex.siem_outbox;
                 DELETE FROM defnex.schema_migrations WHERE version=8;""")
    if version < 7:
        sql(legacy, "DROP TABLE defnex.ui_sessions, defnex.login_windows; DELETE FROM defnex.schema_migrations WHERE version=7;")
    if version == 5:
        sql(legacy, "DROP TABLE defnex.backup_agent, defnex.backup_jobs; DELETE FROM defnex.schema_migrations WHERE version=6;")
    body = docker("pg_dump", "-U", "defnex", "-Fc", "-n", "defnex", legacy)
    digest = hashlib.sha256(body).hexdigest()
    run = uuid.uuid4().hex
    request("PUT", f"/defnex/backups/{run}/{digest}.part", body)
    legacy_manifest = json.dumps(dict(format="defnex.pg_dump.v1", schema_version=version, started_at=receipt["started_at"],
                         run=run, bytes=len(body), sha256=digest, parts=[digest])).encode()
    legacy_id = hashlib.sha256(legacy_manifest).hexdigest()
    request("PUT", "/defnex/backups/manifests/" + legacy_id + ".json", legacy_manifest)
    cli(upgraded, "backup", "restore", "--id", legacy_id, "--confirm-empty-database", upgraded)
    assert sql(upgraded, "SELECT max(version) FROM defnex.schema_migrations") == "12"
    assert sql(upgraded, "SELECT last_seen IS NULL FROM defnex.backup_agent") == "t"

# Simulate a missing dependency outside the managed schema. The SQL restore
# must roll back even when earlier DDL succeeded. Use two new test databases.
partial = "partial_" + uuid.uuid4().hex
isolated = "isolated_" + uuid.uuid4().hex
for database in (partial, isolated):
    docker("createdb", "-U", "postgres", "-O", "defnex", database)
cli(partial, "init")
sql(partial, "CREATE TYPE public.external AS ENUM ('value'); CREATE TABLE defnex.zz_missing (x public.external)")
broken = cli(partial, "backup", "run")
cli(isolated, "backup", "restore", "--id", broken["id"], "--confirm-empty-database", isolated, fail=True)
assert sql(isolated, "SELECT to_regnamespace('defnex') IS NULL") == "t"
print("PostgreSQL scheduled and multi-part backup, corruption refusal, rollback and isolated recovery passed")
