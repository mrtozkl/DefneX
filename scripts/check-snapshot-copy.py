"""Resumable PostgreSQL snapshot in the disposable PostgreSQL 16 CI container."""
import os
import socket
import http.client
import json
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time


if os.environ.get("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 3 or not __debug__:
    sys.exit("Requires the disposable CI cluster and assertions enabled")
container, binary = sys.argv[1:]
if not re.fullmatch("[0-9a-f]{64}", container):
    sys.exit("Expected a container ID")
endpoint = subprocess.check_output(["docker", "port", container, "5432/tcp"], text=True).strip()
if not re.fullmatch(r"127\.0\.0\.1:[0-9]+", endpoint):
    sys.exit("Expected a single ephemeral loopback port")


def sql(query):
    return subprocess.check_output(
        ["docker", "exec", "-i", container, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
         "-U", "postgres", "-d", "postgres"], input=query, text=True, timeout=15
    ).strip()


password = secrets.token_hex(24)
sql(Path("deployment/postgres/snapshot-parts.sql").read_text(encoding="utf-8"))
sql(f"""
CREATE ROLE copy_fixture LOGIN REPLICATION PASSWORD '{password}';
GRANT USAGE ON SCHEMA defnex_control TO copy_fixture;
GRANT SELECT, INSERT, UPDATE, DELETE ON defnex_control.snapshot_plans, defnex_control.snapshot_parts TO copy_fixture;
CREATE TABLE copy_src(id integer PRIMARY KEY, label text NOT NULL);
CREATE TABLE copy_dst(LIKE copy_src INCLUDING ALL);
CREATE TABLE copy_log(id integer PRIMARY KEY, pid int);
CREATE FUNCTION log_copy() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_sleep(0.02);
    INSERT INTO copy_log VALUES(NEW.id,pg_backend_pid());
    RETURN NEW;
END $$;
CREATE TRIGGER log_copy BEFORE INSERT ON copy_dst FOR EACH ROW EXECUTE FUNCTION log_copy();
GRANT INSERT ON copy_log TO copy_fixture;
GRANT SELECT ON copy_src TO copy_fixture;
GRANT SELECT, INSERT, UPDATE, DELETE ON copy_dst TO copy_fixture;
CREATE PUBLICATION copy_fixture FOR TABLE copy_src;
INSERT INTO copy_src SELECT n,'sensitive-value-'||n FROM generate_series(1,30) n;
""")
with tempfile.TemporaryDirectory() as raw:
    tmp = Path(raw)
    env = {k: v for k,v in os.environ.items() if not k.startswith("DEFNEX_")}
    key = secrets.token_hex(32)
    env.update(DEFNEX_SNAPSHOT_KEY=key, COPY_PASSWORD=password)
    conn = f"""
host = "127.0.0.1"
port = {endpoint.split(':')[1]}
database = "postgres"
username = "copy_fixture"
password = "${{COPY_PASSWORD}}"
"""
    cfg = f"""
pipeline_id = "copy-job"
[engine]
snapshot_mode = "initial_and_cdc"
snapshot_chunk_rows = 3
snapshot_parallelism = 3
max_events_per_second = 15
batch_size = 1
batch_timeout_ms = 20
max_retries = 0
[checkpoint]
path = "copy.json"
[source]
engine = "postgres"
{conn}
slot_name = "copy_slot"
publication_name = "copy_fixture"
[target]
engine = "postgres"
{conn}
[[mappings]]
source_namespace = "public"
source_name = "copy_src"
target_namespace = "public"
target_name = "copy_dst"
key_columns = ["id"]
"""
    def run(count, ok=True, config=cfg):
        (tmp / "copy.toml").write_text(config)
        result = subprocess.run([str(Path(binary).resolve()), "run", "--config", "copy.toml",
                                 "--max-batches", str(count)], cwd=tmp, env=env, timeout=35,
                                capture_output=True, text=True)
        if (result.returncode == 0) != ok:
            raise AssertionError((result.stdout+result.stderr).replace(password,"***").replace(key,"***")[-1000:])

    run(1, False, cfg.replace("batch_size = 1","snapshot_max_bytes = 1\nbatch_size = 1"))
    assert sql("SELECT count(*) FROM defnex_control.snapshot_plans") == "0"
    run(1)
    assert not (tmp / "copy.json").exists()
    assert sql("SELECT count(*) FROM copy_dst") == "3"
    assert sql("SELECT count(payload) FROM defnex_control.snapshot_parts") == "9"
    assert sql("SELECT bool_and(position('sensitive-value'::bytea IN payload)=0) FROM defnex_control.snapshot_parts") == "t"
    # New source rows must wait for CDC, even after restarting the worker.
    sql("INSERT INTO copy_src VALUES(31,'cdc')")
    env["DEFNEX_SNAPSHOT_KEY"] = secrets.token_hex(32)
    run(1, False)
    env["DEFNEX_SNAPSHOT_KEY"] = key
    run(1, False, cfg.replace('target_name = "copy_dst"', 'target_name = "other"'))
    assert sql("SELECT count(*) FROM copy_log") == "3"
    # Reject one part. Its data and its completion marker must both roll back.
    sql("ALTER TABLE copy_dst ADD CONSTRAINT reject_part CHECK(id<>5)")
    run(1, False)
    assert sql("SELECT count(payload) FROM defnex_control.snapshot_parts") == "9"
    sql("ALTER TABLE copy_dst DROP CONSTRAINT reject_part")
    start = time.monotonic()
    run(9)
    assert time.monotonic() - start >= 1.75, "writers did not share the 15 events/s budget"
    checkpoint = json.loads((tmp / "copy.json").read_text())
    assert checkpoint["events_applied"] == 30 and checkpoint["batch_seq"] == 10
    assert sql("SELECT count(*) FROM copy_dst") == "30"
    assert sql("SELECT count(DISTINCT pid) FROM copy_log WHERE id>3") == "3"
    assert sql("SELECT count(*) FROM defnex_control.snapshot_plans") == "0"
    run(1)
    assert sql("SELECT count(*) FROM copy_log") == "31"
    assert sql("SELECT count(*) FROM (TABLE copy_src EXCEPT TABLE copy_dst) t") == "0"
    assert json.loads((tmp / "copy.json").read_text())["events_applied"] == 31
    print("Consistent snapshot, quota, guarded resume, parallel apply, rollback and CDC handoff passed")

    # Run a saved, single-start schedule through the authenticated UI and the same
    # PostgreSQL catalog, using a new management database within this disposable cluster.
    metadata_db = "schedule_" + secrets.token_hex(8)
    subprocess.run(["docker","exec",container,"createdb","-U","postgres","-O","defnex",metadata_db],check=True)
    sql("""CREATE TABLE copy_scheduled (LIKE copy_src INCLUDING ALL);
        GRANT SELECT,INSERT,UPDATE,DELETE ON copy_scheduled TO copy_fixture;""")
    workspace = f"""
[databases.src]
engine = "postgres"
{conn}
[databases.dst]
engine = "postgres"
{conn}
[[jobs]]
job_id = "scheduled"
source_db_id = "src"
target_db_id = "dst"
checkpoint_path = "scheduled.json"
[jobs.source_options]
slot_name = "scheduled_slot"
publication_name = "copy_fixture"
[jobs.engine]
snapshot_mode = "initial_only"
snapshot_chunk_rows = 5
snapshot_parallelism = 2
[jobs.target_options]
auto_create_target = false
[[jobs.mappings]]
source_namespace = "public"
source_name = "copy_src"
target_namespace = "public"
target_name = "copy_scheduled"
key_columns = ["id"]
"""
    env.update(DEFNEX_METADATA_HOST="127.0.0.1", DEFNEX_METADATA_PORT=endpoint.split(":")[1],
               DEFNEX_METADATA_DATABASE=metadata_db, DEFNEX_METADATA_TLS="false",
               DEFNEX_METADATA_PASSWORD=os.environ["DEFNEX_METADATA_PASSWORD"],
               DEFNEX_UI_USER="admin", DEFNEX_UI_ROLES='{"local:admin":"admin"}', DEFNEX_UI_PASSWORD=secrets.token_hex(24))
    (tmp / "workspace.toml").write_text(workspace.replace("${COPY_PASSWORD}", password))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    ui = subprocess.Popen([str(Path(binary).resolve()),"ui","--config","workspace.toml","--auth-enabled",
                           "--bind",f"127.0.0.1:{port}"], cwd=tmp, env=env, stderr=subprocess.DEVNULL)
    cookie = ""

    def api(method, path, data=None, expected=200):
        global cookie
        conn = http.client.HTTPConnection("127.0.0.1",port,timeout=20)
        try:
            conn.request(method,"/api/"+path,json.dumps(data) if data else None,
                         {"Cookie":cookie,"Content-Type":"application/json"})
            response = conn.getresponse()
            if response.getheader("set-cookie"):
                cookie=response.getheader("set-cookie").split(";")[0]
            body=response.read()
            assert response.status==expected,(path,response.status)
            return json.loads(body)
        finally:
            conn.close()

    try:
        for _ in range(80):
            assert ui.poll() is None, "console stopped"
            try:
                api("POST","auth/login",dict(provider="local",username="admin",password=env["DEFNEX_UI_PASSWORD"]))
                break
            except ConnectionRefusedError:
                time.sleep(0.25)
        table=dict(workspace_version=1, database_id="src",schema="public",table="copy_src")
        base=api("POST","schema/compare",dict(table,revision=0))
        assert base["baseline"]["columns"]==base["columns"] and len(base["columns"])==2
        sql("ALTER TABLE copy_src ADD COLUMN extra int")
        diff=api("POST","schema/compare",table)
        assert diff["baseline"]==base["baseline"] and len(diff["columns"])==3
        api("POST","schema/compare",dict(table,revision=0),409)
        sql("ALTER TABLE copy_src DROP COLUMN extra")
        plan=dict(job_id="scheduled",workspace_version=1,revision=0,next_ms=int(time.time()*1000)+3000,every_minutes=0)
        api("PUT","schedules",plan)
        api("PUT","schedules",plan,409)
        for _ in range(60):
            saved=api("GET","schedules")[0]
            if saved["outcome"]=="started" and sql("SELECT count(*) FROM copy_scheduled")=="31":
                break
            time.sleep(0.5)
        else:
            raise AssertionError(("scheduled start",saved["outcome"]))
        assert saved["next_run"] is None
        print("Authenticated schedule, real worker launch, live schema comparison and stale writes passed")
    finally:
        ui.terminate()
        ui.wait(timeout=15)
