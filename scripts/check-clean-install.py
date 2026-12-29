"""Create isolated, disposable services and use a freshly built CLI. Run from repository root."""

import argparse
import math
from contextlib import contextmanager
import os
from pathlib import Path
import secrets
import subprocess as sp
import sys
import tempfile
import time

parser = argparse.ArgumentParser()
parser.add_argument("binary", type=Path)
parser.add_argument("--oracle", action="store_true")
parser.add_argument("--mssql", action="store_true")
parser.add_argument("--kafka", action="store_true")
parser.add_argument("--mongo", action="store_true")
parser.add_argument("--couchbase", action="store_true")
parser.add_argument("--relational-recovery", action="store_true", help="Focused SQL Server or Oracle source, catalog and delivery tests")
parser.add_argument("--image", help="Linux runtime image for interruption tests")
parser.add_argument("--hours", type=float, default=0)
parser.add_argument(
    "--soak-only",
    action="store_true",
    help="Use a private PostgreSQL cluster with no host ports or unrelated replication slots",
)
parser.add_argument(
    "--stop-file",
    type=Path,
    help="Stop a soak run and release its isolated resources if this file appears",
)
args = parser.parse_args()
if (
    not __debug__
    or not args.binary.is_file()
    or not math.isfinite(args.hours)
    or args.hours < 0
    or ((args.hours or args.soak_only) and not args.image)
):
    parser.error("Provide an existing CLI, enable assertions, and set --image for soak runs")
if args.soak_only and any((args.oracle, args.mongo, args.kafka, args.mssql, args.couchbase)):
    parser.error("--soak-only runs the isolated interruption and load tests only")
if args.hours >= 1 and not args.soak_only:
    parser.error("Use --soak-only for extended runs to keep unrelated logical slots out of the fixture")
if args.relational_recovery and (not (args.mssql or args.oracle) or args.mongo or args.kafka or args.couchbase or args.image):
    parser.error("Run --relational-recovery with --mssql and/or --oracle only")
if args.mssql and os.environ.get("ACCEPT_EULA") != "Y":
    parser.error("Set ACCEPT_EULA=Y only if authorized to accept the SQL Server Developer license")
binary = str(args.binary.resolve())
env = {k: v for k, v in os.environ.items() if not k.startswith("DEFNEX_")}
env.update(
    POSTGRES_PASSWORD=secrets.token_hex(24),
    DEFNEX_METADATA_PASSWORD=secrets.token_hex(24),
    DEFNEX_METADATA_HOST="127.0.0.1",
    DEFNEX_METADATA_TLS="false",
    DEFNEX_TEST_METADATA="1",
    DEFNEX_SNAPSHOT_KEY=secrets.token_hex(32),
    SOURCE_PASSWORD="Aa1" + secrets.token_hex(10),
)
root = Path(__file__).resolve().parents[1]


def docker(*command, data=None, timeout=90, extra=None):
    result = sp.run(
        ["docker", *command],
        text=True,
        encoding="utf-8",
        errors="replace",
        input=data,
        capture_output=True,
        env={**env, **(extra or {})},
        timeout=timeout,
    )
    if result.returncode:
        raise RuntimeError(command[0] + " failed: " + result.stderr[-400:])
    return result.stdout.strip()


@contextmanager
def service(image, port, options=(), cmd=(), extra=None):
    publish = (
        ["-p", f"127.0.0.1::{port}"]
        if port
        else ["--network", "bridge", "--cpus", "1", "--memory", "512m"]
    )
    cid = docker("run", "-d", *publish, *options, image, *cmd, extra=extra, timeout=360)
    try:
        if not port:
            yield cid, None
            return
        endpoint = docker("port", cid, str(port) + "/tcp")
        assert endpoint.startswith("127.0.0.1:") and "\n" not in endpoint
        yield cid, int(endpoint.split(":")[1])
    finally:
        docker("rm", "-fv", cid)


def wait(check, seconds=90):
    deadline = time.monotonic() + seconds
    while True:
        try:
            if check():
                return
        except RuntimeError:
            if time.monotonic() >= deadline:
                raise
        if time.monotonic() >= deadline:
            raise TimeoutError("service or expected data not ready")
        time.sleep(1)


def sql(query, db="postgres"):
    return docker(
        "exec",
        "-i",
        pg,
        "psql",
        "-XqAt",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        "postgres",
        "-d",
        db,
        data=query,
    )


def cli(*command, ok=True, environment=None, timeout=60):
    result = sp.run(
        [binary, *command],
        cwd=tmp,
        env=environment or env,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        timeout=timeout,
    )
    if (result.returncode == 0) != ok:
        msg = result.stderr + result.stdout
        for name, value in env.items():
            if value and ("PASSWORD" in name or "KEY" in name):
                msg = msg.replace(value, "***")
        raise AssertionError(msg[-1400:])
    return result.stdout


def foreign_copy(engine, port, schema, user, settings, insert):
    dst = "dst_" + engine
    sql(f"CREATE TABLE {dst}(id bigint PRIMARY KEY, label text NOT NULL)")
    location = "FREEPDB1" if engine == "oracle" else "fixture"
    mapping = 'column_renames = { ID = "id", LABEL = "label" }' if engine == "oracle" else ""
    src, key = ("ITEMS", "ID") if engine == "oracle" else ("items", "id")
    config = f"""
pipeline_id = "{dst}"
[engine]
snapshot_mode = "initial_only"
snapshot_chunk_rows = 3
snapshot_parallelism = 2
max_retries = 0
[checkpoint]
path = "{dst}.json"
[source]
engine = "{engine}"
host = "127.0.0.1"
port = {port}
username = "{user}"
password = "${{SOURCE_PASSWORD}}"
{settings}
[target]
engine = "postgres"
host = "127.0.0.1"
port = {pg_port}
database = "postgres"
username = "postgres"
password = "${{POSTGRES_PASSWORD}}"
[[mappings]]
source_namespace = "{schema}"
source_name = "{src}"
target_namespace = "public"
target_name = "{dst}"
key_columns = ["{key}"]
{mapping}
"""
    path = tmp / "foreign.toml"
    path.write_text(config)
    cli("run", "--config", str(path), "--max-batches", "1", timeout=90)
    assert sql(f"SELECT count(*) FROM {dst}") == "3"
    insert()
    path.write_text(config.replace(location, "changed"))
    cli("run", "--config", str(path), ok=False)
    assert sql(f"SELECT count(*) FROM {dst}") == "3"
    path.write_text(config)
    cli("run", "--config", str(path))
    assert sql(f"SELECT count(*) FROM {dst} WHERE id <= 12 AND label='item-'||id") == "12"
    assert sql(f"SELECT count(*) FROM {dst}") == "12"
    assert sql(f"SELECT count(*) FROM defnex_control.snapshot_plans WHERE pipeline_id='{dst}'") == "0"
    print(engine, "consistent capture, identity guard, restart and parallel apply passed", flush=True)


def native_receipts(engine, port, command):
    """A target transaction, its receipt and the source cursor must survive independent failures."""
    import json

    mongo, oracle = engine == "mongodb", engine == "oracle"
    job = "rc_" + engine
    schema = "shop" if mongo else ("COPYTEST" if oracle else "dbo")
    table = "rc_a"
    database = job + "_" + secrets.token_hex(4)
    docker("exec", pg, "createdb", "-U", "postgres", "-O", "defnex", database)
    settings = dict(env, DEFNEX_METADATA_DATABASE=database)
    sql(
        f"""CREATE TABLE {job}_a(id int PRIMARY KEY,label text NOT NULL);
CREATE TABLE {job}_b(LIKE {job}_a INCLUDING ALL);
CREATE PUBLICATION {job}_pub FOR TABLE {job}_a,{job}_b;
SELECT pg_create_logical_replication_slot('{job}_slot','pgoutput');
INSERT INTO {job}_a VALUES(1,'one');"""
    )
    if mongo:
        command("db.getSiblingDB('shop').createCollection('rc_a',{validator:{id:{$ne:2}}})")
        connection = 'database="shop"\nuri="${DOCUMENT_URI}"'
    else:
        setup = (root / "deployment" / engine / "delivery-receipts.sql").read_text()
        if oracle:
            command(
                "ALTER SESSION SET CURRENT_SCHEMA=COPYTEST;\n"
                + setup
                + """
CREATE TABLE rc_a("id" NUMBER(10) PRIMARY KEY,"label" VARCHAR2(50));
CREATE TABLE rc_b("id" NUMBER(10) PRIMARY KEY,"label" VARCHAR2(50),CONSTRAINT rc_block CHECK("id"<>2));"""
            )
            table = "RC_A"
            connection = 'username="COPYTEST"\nservice_name="FREEPDB1"'
        else:
            command(
                "USE fixture;\n"
                + setup
                + """
CREATE TABLE dbo.rc_a(id int PRIMARY KEY,label nvarchar(50));
CREATE TABLE dbo.rc_b(id int PRIMARY KEY,label nvarchar(50),CONSTRAINT rc_block CHECK(id<>2));"""
            )
            connection = 'username="sa"\ndatabase="fixture"'
        connection += '\npassword="${SOURCE_PASSWORD}"'
        (tmp / "secrets.env").write_text(
            "SOURCE_PASSWORD="
            + env["SOURCE_PASSWORD"]
            + "\nPOSTGRES_PASSWORD="
            + env["POSTGRES_PASSWORD"]
            + "\n"
        )

    def observed(n, label):
        if mongo:
            return command(
                f"print(db.getSiblingDB('shop').rc_a.countDocuments({{id:2,label:'{label}'}}))"
            ) == str(n)
        text = (
            f"SELECT 'matches-' || COUNT(*) FROM copytest.rc_a WHERE \"id\"=2 AND \"label\"='{label}';"
            if oracle
            else f"USE fixture; SELECT CONCAT('matches-',count(*)) FROM dbo.rc_a WHERE id=2 AND label='{label}';"
        )
        return f"matches-{n}" in command(text)

    config = f"""[databases.src]
engine="postgres"
host="127.0.0.1"
port={pg_port}
database="postgres"
username="postgres"
password="${{POSTGRES_PASSWORD}}"
[databases.dst]
engine="{engine}"
host="127.0.0.1"
port={port}
{connection}
[[jobs]]
job_id="{job}"
source_db_id="src"
target_db_id="dst"
checkpoint_path="{job}.json"
[jobs.source_options]
slot_name="{job}_slot"
publication_name="{job}_pub"
[jobs.engine]
target_fencing=true
target_receipts=true
preserve_transactions={str(not mongo).lower()}
catalog_guard={str(not mongo).lower()}
batch_size=1
batch_timeout_ms=100
[jobs.target_options]
auto_create_target=false
"""
    for suffix in ["a"] if mongo else ["a", "b"]:
        config += f"""[[jobs.mappings]]
source_namespace="public"
source_name="{job}_{suffix}"
target_namespace="{schema}"
target_name="{table if suffix=='a' else ('RC_B' if oracle else 'rc_b')}"
key_columns=["id"]
"""
    path = tmp / (job + ".toml")
    path.write_text(config)

    def check(*args, ok=True):
        return cli(*args, ok=ok, environment=settings, timeout=45)

    check("metadata", "workspace-import", "--path", str(path))
    run = ["run", "--job", job, "--once"]
    check(*run)
    assert sql("SELECT batch_seq FROM defnex.checkpoints", database) == "1"
    second = "" if mongo else f"INSERT INTO {job}_b VALUES (2,'second table');"
    sql(f"BEGIN; INSERT INTO {job}_a VALUES (2,'two');{second} COMMIT;")
    check(*run, ok=False)
    assert observed(0, "two")
    assert sql("SELECT batch_seq FROM defnex.checkpoints", database) == "1"
    if mongo:
        command("db.getSiblingDB('shop').runCommand({collMod:'rc_a',validator:{}})")
    else:
        command(
            "ALTER TABLE copytest.rc_b DROP CONSTRAINT rc_block;"
            if oracle
            else "USE fixture; ALTER TABLE dbo.rc_b DROP CONSTRAINT rc_block;"
        )
        # A length change is not visible to pgoutput on the upstream database.
        command(
            'ALTER TABLE copytest.rc_a MODIFY ("label" VARCHAR2(100));'
            if oracle
            else "USE fixture; ALTER TABLE dbo.rc_a ALTER COLUMN label nvarchar(100);"
        )
        check(*run, ok=False)
        review = ["metadata", "catalog-review", "--job", job]
        diff = json.loads(check(*review))
        assert diff["review"]["catalog"] != diff["review"]["baseline"]
        if args.relational_recovery:
            # Rehearse a DBA applying DDL while the previous plan is under review.
            command('ALTER TABLE copytest.rc_a MODIFY ("label" VARCHAR2(122));'
                    if oracle else "USE fixture; ALTER TABLE dbo.rc_a ALTER COLUMN label nvarchar(122);")
            check(*review, "--approve", diff["digest"], ok=False)
            changed = json.loads(check(*review))
            assert changed["digest"] != diff["digest"]
            assert sql("SELECT batch_seq FROM defnex.checkpoints", database) == "1"
            diff = changed
            print(engine, "DDL during review invalidated stale catalog approval", flush=True)
        check(*review, "--approve", diff["digest"])
    sql(
        """CREATE FUNCTION rc_fail() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'lost checkpoint'; END $$;
CREATE TRIGGER rc_fail BEFORE UPDATE ON defnex.checkpoints FOR EACH ROW EXECUTE FUNCTION rc_fail();""",
        database,
    )
    check(*run, ok=False)
    assert observed(1, "two")
    assert sql("SELECT batch_seq FROM defnex.checkpoints", database) == "1"
    sql("DROP TRIGGER rc_fail ON defnex.checkpoints", database)
    # A repeated upsert would overwrite the change made after the original commit.
    if mongo:
        command("db.getSiblingDB('shop').rc_a.updateOne({id:2},{$set:{label:'retained'}})")
    elif oracle:
        command(
            """UPDATE copytest.rc_a SET "label"='retained' WHERE "id"=2;
COMMIT;"""
        )
    else:
        command("USE fixture; UPDATE dbo.rc_a SET label='retained' WHERE id=2;")
    check(*run)
    assert observed(1, "retained")
    assert sql("SELECT batch_seq FROM defnex.checkpoints", database) == "2"
    if args.relational_recovery:
        running = sp.Popen([binary, *run], cwd=tmp, env=settings, stdout=sp.DEVNULL, stderr=sp.PIPE)
        try:
            wait(lambda: sql(f"SELECT active FROM pg_replication_slots WHERE slot_name='{job}_slot'") == "t", 30)
            command('ALTER TABLE copytest.rc_a MODIFY ("label" VARCHAR2(148));'
                    if oracle else "USE fixture; ALTER TABLE dbo.rc_a ALTER COLUMN label nvarchar(148);")
            assert running.poll() is None
            sql(f"INSERT INTO {job}_a VALUES (3,'three')")
            _, error = running.communicate(timeout=35)
            assert running.returncode != 0 and b"catalog drift" in error
            assert sql("SELECT batch_seq FROM defnex.checkpoints", database) == "2"
            changed = json.loads(check(*review))
            assert changed["review"]["catalog"] != changed["review"]["baseline"]
            check(*review, "--approve", changed["digest"])
            print(engine, "live DDL blocked the next batch until review", flush=True)
        finally:
            if running.poll() is None:
                running.kill()
                running.wait(timeout=10)
    else:
        sql(f"INSERT INTO {job}_a VALUES (3,'three')")
    check(*run)
    assert sql("SELECT batch_seq FROM defnex.checkpoints", database) == "3"
    # Keep the old process connected to management. A newer destination epoch
    # alone must prevent it from committing the next transaction.
    stale = sp.Popen([binary, *run], cwd=tmp, env=settings, stdout=sp.DEVNULL, stderr=sp.PIPE)
    try:
        wait(
            lambda: sql(f"SELECT active FROM pg_replication_slots WHERE slot_name='{job}_slot'") == "t",
            30,
        )
        if mongo:
            command(
                f"db.getSiblingDB('shop').defnex_delivery_receipts.updateOne({{_id:'{job}'}},{{$inc:{{run:NumberLong(1)}}}})"
            )
        elif oracle:
            command(
                f"UPDATE copytest.defnex_delivery_receipts SET run_id=run_id+1 WHERE pipeline_id='{job}';\nCOMMIT;"
            )
        else:
            command(
                f"USE fixture; UPDATE dbo.defnex_delivery_receipts SET run_id=run_id+1 WHERE pipeline_id='{job}';"
            )
        sql(f"UPDATE {job}_a SET label='stale' WHERE id=2")
        _, error = stale.communicate(timeout=25)
        assert stale.returncode != 0 and b"superseded writer" in error
        assert observed(1, "retained")
        assert sql("SELECT batch_seq FROM defnex.checkpoints", database) == "3"
    finally:
        if stale.poll() is None:
            stale.terminate()
            stale.wait(timeout=10)
    print(
        engine,
        "rollback, receipt replay, no repeated upsert and stale writer refusal passed",
        flush=True,
    )


def oracle():
    with service(
        "gvenzl/oracle-free:23.9-slim",
        1521,
        ["-e", "ORACLE_PASSWORD"],
        extra={"ORACLE_PASSWORD": env["SOURCE_PASSWORD"]},
    ) as (cid, port):

        def command(stmt):
            return docker(
                "exec",
                "-i",
                cid,
                "sqlplus",
                "-s",
                "/",
                "as",
                "sysdba",
                data="WHENEVER SQLERROR EXIT FAILURE\nALTER SESSION SET CONTAINER=FREEPDB1;\n"
                + stmt
                + "\nEXIT;\n",
            )

        wait(lambda: "DATABASE IS READY TO USE" in docker("logs", cid), 300)
        if args.relational_recovery:
            # Keep restart SCNs available through log switches in the new disposable CDB.
            docker("exec", "-i", cid, "sqlplus", "-s", "/", "as", "sysdba", timeout=200,
                   data="""WHENEVER SQLERROR EXIT FAILURE
SHUTDOWN IMMEDIATE;
STARTUP MOUNT;
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
BEGIN
  FOR p IN (SELECT name FROM v$pdbs WHERE name='FREEPDB1' AND open_mode='MOUNTED') LOOP
    EXECUTE IMMEDIATE 'ALTER PLUGGABLE DATABASE FREEPDB1 OPEN';
  END LOOP;
END;
/
EXIT;
""")
        command(
            f"""CREATE USER copytest IDENTIFIED BY "{env['SOURCE_PASSWORD']}";
GRANT CREATE SESSION, SELECT_CATALOG_ROLE TO copytest;
ALTER USER copytest QUOTA 10M ON USERS;
CREATE TABLE copytest.items(id NUMBER(10) PRIMARY KEY,label VARCHAR2(50));
INSERT INTO copytest.items SELECT level,'item-'||level FROM dual CONNECT BY level<=12;
COMMIT;"""
        )
        if args.relational_recovery:
            from relational_recovery import source_recovery
            source_recovery("oracle", port, command, tmp, binary, env, pg_port, sql, wait)
        native_receipts("oracle", port, command)
        foreign_copy(
            "oracle",
            port,
            "COPYTEST",
            "COPYTEST",
            'service_name = "FREEPDB1"\nschemas = ["COPYTEST"]\ntables = ["ITEMS"]',
            lambda: command("INSERT INTO copytest.items VALUES(13,'later');\nCOMMIT;"),
        )


def mssql():
    with service(
        "mcr.microsoft.com/mssql/server:2022-latest",
        1433,
        [
            "-e",
            "ACCEPT_EULA",
            "-e",
            "MSSQL_PID=Developer",
            "-e",
            "MSSQL_SA_PASSWORD",
            "-e",
            "MSSQL_AGENT_ENABLED=true",
        ],
        extra={"MSSQL_SA_PASSWORD": env["SOURCE_PASSWORD"]},
    ) as (cid, port):

        def command(stmt):
            return docker(
                "exec",
                "-i",
                "-e",
                "SQLCMDPASSWORD",
                cid,
                "/opt/mssql-tools18/bin/sqlcmd",
                "-S",
                "localhost",
                "-U",
                "sa",
                "-C",
                "-r1",
                "-b",
                "-h",
                "-1",
                "-W",
                data=stmt + "\nGO\n",
                extra={"SQLCMDPASSWORD": env["SOURCE_PASSWORD"]},
            )

        wait(
            lambda: "ready"
            in command(
                "IF EXISTS(SELECT 1 FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent%' AND status=4) AND EXISTS (SELECT 1 FROM msdb.dbo.syssessions WHERE agent_start_date<DATEADD(second,-10,GETDATE())) SELECT 'ready'"
            ),
            180,
        )
        command(
            """CREATE DATABASE fixture;
GO
ALTER DATABASE fixture SET ALLOW_SNAPSHOT_ISOLATION ON;
GO
USE fixture;
EXEC sys.sp_cdc_enable_db;
CREATE TABLE dbo.items(id int PRIMARY KEY,label varchar(50));
DECLARE @attempt int=0;
WHILE 1=1
BEGIN
  BEGIN TRY
    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'items', @role_name=NULL;
    BREAK;
  END TRY
  BEGIN CATCH
    IF ERROR_MESSAGE() NOT LIKE '%14258%' OR @attempt>=20 THROW;
    SET @attempt+=1;
    WAITFOR DELAY '00:00:02';
  END CATCH
END
INSERT INTO dbo.items SELECT value,CONCAT('item-',value) FROM GENERATE_SERIES(1,12);"""
        )
        wait(
            lambda: "done"
            in command("USE fixture; IF EXISTS(SELECT * FROM cdc.dbo_items_CT) SELECT 'done';")
        )
        foreign_copy(
            "mssql",
            port,
            "dbo",
            "sa",
            'database = "fixture"\ncapture_instances = ["dbo_items"]\ntrust_server_certificate = true',
            lambda: command("USE fixture; INSERT INTO dbo.items VALUES(13,'later');"),
        )
        if args.relational_recovery:
            from relational_recovery import source_recovery
            source_recovery("mssql", port, command, tmp, binary, env, pg_port, sql, wait)
        native_receipts("mssql", port, command)


@contextmanager
def metadata_link(port):
    # Drop only the management path. Source and target connections stay healthy.
    import select
    import socket
    import socketserver
    import threading

    cut = threading.Event()
    done = threading.Event()

    class Relay(socketserver.BaseRequestHandler):
        def handle(self):
            with socket.create_connection(("127.0.0.1", port), timeout=5) as upstream:
                try:
                    while not cut.is_set():
                        for sender in select.select([upstream, self.request], [], [], 0.05)[0]:
                            data = sender.recv(65536)
                            if not data:
                                return
                            peer = self.request if sender is upstream else upstream
                            peer.sendall(data)
                except OSError:
                    return
            # The worker has not received a FIN yet. It still thinks it owns the job.
            done.wait(25)

    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Relay) as server:
        server.daemon_threads = True
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield str(server.server_address[1]), cut, done
        finally:
            done.set()
            server.shutdown()
            thread.join()


def guards():
    import json

    db = "guard_" + secrets.token_hex(6)
    docker("exec", pg, "createdb", "-U", "postgres", "-O", "defnex", db)
    review = dict(env, DEFNEX_METADATA_DATABASE=db)
    password_file = tmp / "management-secret"
    password_file.write_text(review.pop("DEFNEX_METADATA_PASSWORD") + "\n")
    review["DEFNEX_METADATA_PASSWORD_FILE"] = str(password_file)
    sql(
        """
CREATE TABLE guard_src(id int PRIMARY KEY,label text NOT NULL);
CREATE TABLE guard_dst(LIKE guard_src INCLUDING ALL, CONSTRAINT block_two CHECK (id<>2));
CREATE TABLE guard_writes(id int);
CREATE FUNCTION guard_log() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO guard_writes VALUES(NEW.id); RETURN NEW; END $$;
CREATE TRIGGER guard_insert AFTER INSERT OR UPDATE ON guard_dst FOR EACH ROW EXECUTE FUNCTION guard_log();
CREATE PUBLICATION guard_pub FOR TABLE guard_src;
SELECT pg_create_logical_replication_slot('guard_slot','pgoutput');
INSERT INTO guard_src VALUES (1,'one');"""
    )
    conn = f"""
engine="postgres"
host="127.0.0.1"
port={pg_port}
database="postgres"
username="postgres"
password="${{POSTGRES_PASSWORD}}"
"""
    (tmp / "secrets.env").write_text("POSTGRES_PASSWORD=" + env["POSTGRES_PASSWORD"] + "\n")
    (tmp / "guard.toml").write_text(
        f"""[databases.left]
{conn}
[databases.right]
{conn}
[[jobs]]
job_id="guard"
source_db_id="left"
target_db_id="right"
checkpoint_path="guard.json"
[jobs.source_options]
slot_name="guard_slot"
publication_name="guard_pub"
[jobs.target_options]
auto_create_target=false
[jobs.engine]
delivery_guard=true
catalog_guard=true
snapshot_mode="cdc_only"
batch_size=1
batch_timeout_ms=40
[[jobs.mappings]]
source_namespace="public"
source_name="guard_src"
target_namespace="public"
target_name="guard_dst"
key_columns=["id"]
schema_evolution=false
"""
    )

    def check(*opts, ok=True):
        return cli(*opts, environment=review, ok=ok, timeout=25)

    check("metadata", "workspace-import", "--path", "guard.toml")
    run = ["run", "--job", "guard", "--once"]
    inspect = ["metadata", "delivery", "--job", "guard"]
    live = ["metadata", "reconcile", "--job", "guard", "--online"]
    check(*run)
    assert sql("SELECT count(*) FROM guard_writes") == "1"
    sql("ALTER TABLE guard_dst ALTER COLUMN label DROP NOT NULL; INSERT INTO guard_src VALUES (2,'two')")
    check(*run, ok=False)
    assert not json.loads(check(*inspect))["pending"]
    sql("ALTER TABLE guard_dst ALTER COLUMN label SET NOT NULL")
    check(*run, ok=False)
    intent = str(json.loads(check(*inspect))["delivery_id"])
    sql("ALTER TABLE guard_dst DROP CONSTRAINT block_two")
    check(*run, ok=False)
    assert sql("SELECT count(*) FROM guard_writes") == "1"
    check(*inspect, "--resolve", intent, "--outcome", "retry", ok=False)
    check(*inspect, "--resolve", intent, "--outcome", "retry", "--confirm-isolated")
    check(*run, ok=False)
    catalog = ["metadata", "catalog-review", "--job", "guard"]
    change = json.loads(check(*catalog))
    assert change["review"]["baseline"] != change["review"]["catalog"]
    check(*catalog, "--approve", "obsolete", ok=False)
    check(*catalog, "--approve", change["digest"])
    check(*catalog, "--approve", change["digest"], ok=False)
    check(*run)
    sql(
        """CREATE FUNCTION fail_cp() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'crash after write'; END $$;
CREATE TRIGGER fail_cp BEFORE UPDATE ON defnex.checkpoints FOR EACH ROW EXECUTE FUNCTION fail_cp();""",
        db,
    )
    sql("INSERT INTO guard_src VALUES(3,'three')")
    check(*run, ok=False)
    assert sql("SELECT count(*) FROM guard_writes") == "3"
    sql("DROP TRIGGER fail_cp ON defnex.checkpoints", db)
    check(*run, ok=False)
    delivery = json.loads(check(*inspect))
    assert str(delivery["delivery_id"]) != intent
    check(*inspect, "--resolve", intent, "--outcome", "applied", "--confirm-isolated", ok=False)
    check(
        *inspect, "--resolve", str(delivery["delivery_id"]), "--outcome", "applied", "--confirm-isolated"
    )
    proc = sp.Popen([binary, *run[:-1]], cwd=tmp, env=review, stdout=sp.DEVNULL)
    try:
        sql("INSERT INTO guard_src VALUES(4,'four')")
        wait(lambda: sql("SELECT count(*) FROM guard_dst") == "4", 20)
        report = json.loads(check(*live))
        assert report["matched"] and report["provisional"] and report["checkpoint_after"]
        assert sql("SELECT count(*) FROM guard_writes") == "4"
    finally:
        proc.terminate()
        proc.wait(timeout=15)
    sql(
        """CREATE FUNCTION guard_delay() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF NEW.id=5 THEN PERFORM pg_sleep(3); END IF; RETURN NEW; END $$;
CREATE TRIGGER guard_wait BEFORE INSERT ON guard_dst FOR EACH ROW EXECUTE FUNCTION guard_delay();"""
    )
    check(*catalog, "--approve", json.loads(check(*catalog))["digest"])
    with metadata_link(pg_port) as (port, cut, release):
        worker = sp.Popen(
            [binary, *run[:-1]],
            cwd=tmp,
            env=dict(review, DEFNEX_METADATA_PORT=port),
            stdout=sp.DEVNULL,
            stderr=sp.DEVNULL,
        )
        try:
            sql("INSERT INTO guard_src VALUES(5,'five')")
            # A disconnected reconciliation client can leave a sleeping backend
            # in another database. Cut the link only during this target write.
            wait(
                lambda: sql(
                    """SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                    WHERE datname=current_database() AND wait_event='PgSleep'
                    AND query ILIKE '%guard_dst%')"""
                )
                == "t",
                20,
            )
            cut.set()
            wait(
                lambda: sql(
                    "SELECT effective_state FROM defnex.run_status ORDER BY run_id DESC LIMIT 1", db
                )
                == "interrupted",
                10,
            )
            check(*run, ok=False)
            assert worker.poll() is None
            wait(lambda: sql("SELECT count(*) FROM guard_writes") == "5", 15)
            sql("INSERT INTO guard_src VALUES(6,'six')")
            check(*run, ok=False)
            assert sql("SELECT count(*) FROM guard_writes") == "5"
        finally:
            # Stop withholding FIN before waiting for the worker. Otherwise
            # graceful shutdown waits for the relay that this block owns.
            release.set()
            worker.terminate()
            try:
                worker.wait(timeout=15)
            except sp.TimeoutExpired:
                worker.kill()
                worker.wait(timeout=5)
                raise
    pending = json.loads(check(*inspect))
    check(
        *inspect, "--resolve", str(pending["delivery_id"]), "--outcome", "applied", "--confirm-isolated"
    )
    check(*run)
    assert sql("SELECT count(DISTINCT id)=6 AND count(*)=6 FROM guard_writes") == "t"
    print(
        "Catalog drift, ambiguous commit, metadata network partition, guarded restart and online comparison passed",
        flush=True,
    )
    # Hold the first version on both sides while the active worker commits a second one.
    sql((root / "deployment/postgres/transaction-receipts.sql").read_text())
    sql(
        """CREATE TABLE history_src(id int PRIMARY KEY,label text NOT NULL);
CREATE TABLE history_dst(LIKE history_src INCLUDING ALL);
CREATE PUBLICATION history_pub FOR TABLE history_src;
SELECT pg_create_logical_replication_slot('history_slot','pgoutput');
CREATE EXTENSION pg_walinspect WITH SCHEMA defnex_control;"""
    )
    workspace = (
        (tmp / "guard.toml").read_text().replace("guard_", "history_").replace('"guard"', '"history"')
    )
    workspace = workspace.replace(
        "delivery_guard=true", "preserve_transactions=true\ntransaction_receipts=true"
    )
    (tmp / "history.toml").write_text(workspace)
    check("metadata", "workspace-import", "--path", "history.toml", "--expected-version", "1")
    exporter = sp.Popen(
        [
            "docker",
            "exec",
            "-i",
            pg,
            "psql",
            "-XqAt",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "postgres",
            "-d",
            "postgres",
        ],
        stdin=sp.PIPE,
        stdout=sp.PIPE,
        text=True,
    )
    anchored = sp.Popen(exporter.args, stdin=sp.PIPE, stdout=sp.PIPE, text=True)
    worker = None
    try:
        anchored.stdin.write(
            "INSERT INTO history_src VALUES(1,'past'); BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT pg_export_snapshot();\n"
        )
        anchored.stdin.flush()
        first_snapshot = anchored.stdout.readline().strip()
        assert first_snapshot
        worker = sp.Popen([binary, "run", "--job", "history"], cwd=tmp, env=review, stdout=sp.DEVNULL)
        wait(lambda: sql("SELECT count(*) FROM history_dst") == "1", 25)
        exporter.stdin.write(
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT pg_export_snapshot(),commit_lsn::text FROM defnex_control.transaction_receipts WHERE pipeline_id='history';\n"
        )
        exporter.stdin.flush()
        snap, lsn = exporter.stdout.readline().strip().split("|")
        sql("UPDATE history_src SET label='current'")
        wait(lambda: sql("SELECT label FROM history_dst") == "current", 25)
        cmd = [
            "metadata",
            "reconcile",
            "--job",
            "history",
            "--online",
            "--source-snapshot",
            snap,
            "--at-lsn",
            lsn,
        ]
        check(*cmd, ok=False)
        report = json.loads(check(*cmd, "--target-snapshot", snap))
        assert report["matched"] and report["receipt_lsn"] == lsn and not report["provisional"]
        check(*cmd, "--target-snapshot", snap, "--verify-source-anchor", ok=False)
        cmd[cmd.index(snap)] = first_snapshot
        verified = json.loads(check(*cmd, "--target-snapshot", snap, "--verify-source-anchor"))
        assert verified["source_anchor_verified"] and verified["matched"]
    finally:
        anchored.communicate(timeout=10)
        exporter.communicate(timeout=10)
        if worker is not None:
            worker.terminate()
            worker.wait(timeout=10)
    print(
        "Historical snapshots while streaming and stale transaction receipt refusal passed", flush=True
    )


def reconcile():
    import json

    sql(
        """CREATE TABLE check_a(id integer PRIMARY KEY,label text, active boolean);
CREATE TABLE check_b(LIKE check_a INCLUDING ALL);
INSERT INTO check_a VALUES (-1,'private-value',true),(1,NULL,false),(3,'three',true),(9,'nine',true);
INSERT INTO check_b VALUES (-1,'wrong',false),(3,'three',true),(5,'extra',false),(9,'nine',true);"""
    )
    # Separate workspace from the optional Kafka pool.
    db = "review_" + secrets.token_hex(6)
    docker("exec", pg, "createdb", "-U", "postgres", "-O", "defnex", db)
    review = dict(env, DEFNEX_METADATA_DATABASE=db)
    conn = f"""
engine="postgres"
host="127.0.0.1"
port={pg_port}
database="postgres"
username="postgres"
password="${{POSTGRES_PASSWORD}}"
"""
    (tmp / "secrets.env").write_text("POSTGRES_PASSWORD=" + env["POSTGRES_PASSWORD"] + "\n")
    (tmp / "reconcile.toml").write_text(
        f"""[databases.left]
{conn}
[databases.right]
{conn}
[[jobs]]
job_id="compare"
source_db_id="left"
target_db_id="right"
checkpoint_path="compare.json"
[jobs.source_options]
slot_name="comparison"
publication_name="comparison"
[jobs.engine]
snapshot_mode="initial_only"
[[jobs.mappings]]
source_namespace="public"
source_name="check_a"
target_namespace="public"
target_name="check_b"
key_columns=["id"]
"""
    )
    cli("metadata", "workspace-import", "--path", "reconcile.toml", environment=review)
    command = ["metadata", "reconcile-window", "--job", "compare"]

    def check(*opts, ok=True):
        output = cli(*command, *opts, environment=review, ok=ok)
        assert "private-value" not in output
        if ok:
            return json.loads(output)

    first = check("--limit", "2")
    assert first["summary"]["changed"] == first["summary"]["missing"] == 1
    assert first["summary"]["next"] == 1
    sql("UPDATE check_a SET active=false WHERE id=-1")
    check("--approve", str(first["report_id"]), ok=False)
    assert sql("SELECT label FROM check_b WHERE id=-1") == "wrong"
    failed = check("--restart", "--limit", "2")
    sql("ALTER TABLE check_b ADD CONSTRAINT no_one CHECK(id <> 1)")
    check("--approve", str(failed["report_id"]), ok=False)
    assert sql("SELECT label FROM check_b WHERE id=-1") == "wrong"
    sql("ALTER TABLE check_b DROP CONSTRAINT no_one")
    page = check("--restart", "--limit", "2")
    assert check("--approve", str(page["report_id"]))["repaired"] == 2
    check("--approve", str(page["report_id"]), ok=False)
    tail = check()
    assert tail["summary"]["extra"] == 1 and tail["summary"]["after"] == 1
    check("--approve", str(tail["report_id"]), ok=False)
    assert sql("SELECT label FROM check_b WHERE id=5") == "extra"
    sql("DELETE FROM check_b WHERE id=5")
    assert check("--restart")["summary"]["matched"] is True
    before = len(check("--history"))
    if os.name == "posix":
        # Hold the third scheduled insert so SIGTERM arrives during a scan,
        # after at least one polling interval and outside the timer wait.
        sql(
            f"""CREATE FUNCTION delay_report() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT count(*) FROM defnex.reconcile_reports) = {before + 2} THEN
        PERFORM pg_sleep(5);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER delay_report BEFORE INSERT ON defnex.reconcile_reports
FOR EACH ROW EXECUTE FUNCTION delay_report();""",
            db,
        )
    proc = sp.Popen(
        [binary, *command, "--limit", "2", "--every-seconds", "1"],
        cwd=tmp,
        env=review,
        stdout=sp.DEVNULL,
    )
    try:
        wait(lambda: int(sql("SELECT count(*) FROM defnex.reconcile_reports", db)) >= before + 2, 20)
        if os.name == "posix":
            wait(
                lambda: sql(
                    """SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                    WHERE datname=current_database() AND wait_event='PgSleep'
                    AND query LIKE '%INSERT INTO defnex.reconcile_reports%')""",
                    db,
                )
                == "t",
                15,
            )
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except sp.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
            raise
    if os.name == "posix":
        assert proc.returncode == 0, "scheduled reconciliation failed to shut down cleanly"
    assert all(item["state"] == "matched" for item in check("--history")[:2])
    print(
        "Incremental reports, schedule, stale/repeated approval refusal and transactional repair passed",
        flush=True,
    )


def document_copy(engine, settings, entity, schema, total):
    dst = "staged_" + engine
    width = 2 if engine == "mongodb" else 1
    sql(f"CREATE TABLE {dst}(id bigint PRIMARY KEY,label text NOT NULL)")
    path = tmp / "document.toml"
    config = f"""
pipeline_id="{dst}"
[engine]
snapshot_mode="initial_only"
snapshot_chunk_rows=3
snapshot_parallelism={width}
max_retries=0
[checkpoint]
path="{dst}.json"
[source]
engine="{engine}"
{settings}
[target]
engine="postgres"
host="127.0.0.1"
port={pg_port}
database="postgres"
username="postgres"
password="${{POSTGRES_PASSWORD}}"
[[mappings]]
{schema}
source_name="{entity}"
target_namespace="public"
target_name="{dst}"
key_columns=["id"]
mapped_columns=["id","label"]
drop_unmapped_columns=true
"""
    if width == 1:
        path.write_text(config.replace("snapshot_parallelism=1", "snapshot_parallelism=2"))
        cli("validate", "--config", str(path), ok=False)
    path.write_text(config)
    cli("run", "--config", str(path), "--max-batches", "1", timeout=90)
    assert sql(f"SELECT count(*) FROM {dst}") == "3"
    cli("run", "--config", str(path))
    assert sql(f"SELECT count(*) FROM {dst} WHERE label='ok' AND id>=0 AND id<{total}") == str(total)
    assert sql(f"SELECT count(*) FROM defnex_control.snapshot_plans WHERE pipeline_id='{dst}'") == "0"
    print(engine, "staged copy and restart passed", flush=True)


def mongo_delivery(port, command, cid_for_mongo):
    import json
    import socket
    from urllib.request import urlopen

    db = "documents_" + secrets.token_hex(6)
    docker("exec", pg, "createdb", "-U", "postgres", "-O", "defnex", db)
    review = dict(env, DEFNEX_METADATA_DATABASE=db, DEFNEX_PASSWORD_REFRESH_SECONDS="1")
    command("db.getSiblingDB('shop').createCollection('outgoing')")
    sql(
        """CREATE TABLE send_doc(id int PRIMARY KEY,label text);
CREATE PUBLICATION send_pub FOR TABLE send_doc;
SELECT pg_create_logical_replication_slot('send_slot','pgoutput');
INSERT INTO send_doc VALUES(1,'one');"""
    )
    credentials = tmp / "secrets.env"

    def rotate(first):
        password = secrets.token_hex(16)
        # Keep fixture credentials out of command arguments.
        action = (
            "createUser({user:'replica',roles:['readWrite',{role:'read',db:'local'}],pwd:'"
            + password
            + "'})"
            if first
            else "changeUserPassword('replica','" + password + "')"
        )
        docker(
            "exec",
            "-i",
            cid_for_mongo,
            "mongosh",
            "--quiet",
            data="db.getSiblingDB('shop')." + action + ";",
        )
        uri = f"mongodb://replica:{password}@127.0.0.1:{port}/shop?directConnection=true&replicaSet=rs0"
        credentials.write_text(
            "POSTGRES_PASSWORD=" + env["POSTGRES_PASSWORD"] + "\nDOCUMENT_URI=" + uri + "\n"
        )

    rotate(True)
    (tmp / "deliver.toml").write_text(
        f"""[databases.inbound]
engine="postgres"
host="127.0.0.1"
port={pg_port}
database="postgres"
username="postgres"
password="${{POSTGRES_PASSWORD}}"
[databases.outbound]
engine="mongodb"
database="shop"
uri="${{DOCUMENT_URI}}"
[[jobs]]
job_id="send"
source_db_id="inbound"
target_db_id="outbound"
checkpoint_path="send.json"
[jobs.source_options]
slot_name="send_slot"
publication_name="send_pub"
[jobs.engine]
delivery_guard=true
target_fencing=true
batch_size=1
batch_timeout_ms=50
[jobs.target_options]
auto_create_target=false
ordered_writes=true
[[jobs.mappings]]
source_namespace="public"
source_name="send_doc"
target_namespace="shop"
target_name="outgoing"
key_columns=["id"]
"""
    )
    cli("metadata", "workspace-import", "--path", "deliver.toml", environment=review)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    run = ["run", "--job", "send"]

    def refreshed(side="target"):
        with urlopen("http://" + address + "/metrics", timeout=2) as resp:
            return any(
                line.startswith("defnex_password_refresh_total{")
                and f'side="{side}",result="success"' in line
                and line.endswith(" 1")
                for line in resp.read().decode().splitlines()
            )

    proc = sp.Popen([binary, *run, "--metrics-bind", address], cwd=tmp, env=review, stdout=sp.DEVNULL)
    try:
        wait(lambda: sql("SELECT batch_seq FROM defnex.checkpoints", db) == "1", 25)
        rotate(False)
        wait(refreshed, 20)
        sql(
            """CREATE FUNCTION fail_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'checkpoint unavailable'; END $$;
CREATE TRIGGER fail_cp BEFORE UPDATE ON defnex.checkpoints FOR EACH ROW EXECUTE FUNCTION fail_checkpoint();""",
            db,
        )
        sql("INSERT INTO send_doc VALUES(2,'two')")
        assert proc.wait(timeout=20) != 0
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=10)
    count = "print(db.getSiblingDB('shop').outgoing.countDocuments({}))"
    assert command(count) == "2"
    inspect = ["metadata", "delivery", "--job", "send"]
    pending = json.loads(cli(*inspect, environment=review))
    assert pending["pending"] and pending["batch_seq"] == 2
    sql("DROP TRIGGER fail_cp ON defnex.checkpoints", db)
    cli(*run, "--once", ok=False, environment=review, timeout=10)
    cli(
        *inspect,
        "--resolve",
        str(pending["delivery_id"]),
        "--outcome",
        "applied",
        "--confirm-isolated",
        environment=review,
    )
    sql("INSERT INTO send_doc VALUES(3,'three')")
    cli(*run, "--once", environment=review)
    assert command(count) == "3"
    assert sql("SELECT batch_seq FROM defnex.checkpoints", db) == "3"
    print("MongoDB target password refresh, guarded delivery and recovery passed", flush=True)
    sql(
        """CREATE TABLE receive_doc(id int PRIMARY KEY,label text);
CREATE TABLE receive_log(id int UNIQUE);
CREATE FUNCTION track_receive() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO receive_log VALUES (NEW.id); RETURN NEW; END $$;
CREATE TRIGGER only_once AFTER INSERT OR UPDATE ON receive_doc FOR EACH ROW EXECUTE FUNCTION track_receive();"""
    )
    # Reuse the pinned credential references for a separate MongoDB reader.
    databases = (tmp / "deliver.toml").read_text().split("[[jobs]]")[0]
    (tmp / "receive.toml").write_text(
        databases
        + """[[jobs]]
job_id="receive"
source_db_id="outbound"
target_db_id="inbound"
checkpoint_path="receive.json"
[jobs.source_options]
collections=["incoming"]
[jobs.target_options]
auto_create_target=false
[jobs.engine]
delivery_guard=true
batch_size=1
batch_timeout_ms=50
[[jobs.mappings]]
source_namespace="shop"
source_name="incoming"
target_namespace="public"
target_name="receive_doc"
key_columns=["id"]
mapped_columns=["id","label"]
drop_unmapped_columns=true
"""
    )
    cli(
        "metadata",
        "workspace-import",
        "--path",
        "receive.toml",
        "--expected-version",
        "1",
        environment=review,
    )
    command("db.getSiblingDB('shop').incoming.insertOne({_id:1,id:1,label:'a'})")
    proc = sp.Popen(
        [binary, "run", "--job", "receive", "--metrics-bind", address, "--max-batches", "2"],
        cwd=tmp,
        env=review,
        stdout=sp.DEVNULL,
    )
    try:
        wait(
            lambda: sql("SELECT batch_seq FROM defnex.checkpoints WHERE pipeline_id='receive'", db)
            == "1",
            20,
        )
        rotate(False)
        wait(lambda: refreshed("source"), 20)
        command("db.getSiblingDB('shop').incoming.insertOne({_id:2,id:2,label:'b'})")
        assert proc.wait(timeout=25) == 0
        assert sql("SELECT count(*) FROM receive_log") == "2"
        assert sql("SELECT string_agg(label,'' ORDER BY id) FROM receive_doc") == "ab"
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=10)
    print("MongoDB source reconnected at checkpoint with two distinct target writes", flush=True)


def mongo():
    with service("mongo:7.0", 27017, cmd=["--replSet", "rs0", "--bind_ip_all"]) as (cid, port):

        def command(js):
            return docker("exec", cid, "mongosh", "--quiet", "--eval", js)

        wait(lambda: "ready" in command("print('ready')"))
        command("rs.initiate({_id:'rs0',members:[{_id:0,host:'127.0.0.1:27017'}]})")
        wait(lambda: "true" in command("print(db.hello().isWritablePrimary)"))
        command(
            "db.getSiblingDB('shop').items.insertMany(Array.from({length:12},(_,id)=>({_id:id,id,label:'ok'})))"
        )
        document_copy(
            "mongodb",
            f'uri="mongodb://127.0.0.1:{port}/?directConnection=true&replicaSet=rs0"\ndatabase="shop"\ncollections=["items"]',
            "items",
            'source_namespace="shop"',
            12,
        )
        mongo_delivery(port, command, cid)
        native_receipts("mongodb", port, command)


def couchbase():
    # The advertised DCP endpoint on this single node is 127.0.0.1:11210.
    cid = docker(
        "run", "-d", "-p", "127.0.0.1:11210:11210", "couchbase/server:community-7.6.2", timeout=360
    )
    try:
        wait(lambda: "pools" in docker("exec", cid, "curl", "-fsS", "http://127.0.0.1:8091/pools"), 180)

        def admin(*opts):
            return docker("exec", cid, "/opt/couchbase/bin/couchbase-cli", *opts)

        password = env["SOURCE_PASSWORD"]
        admin(
            "cluster-init",
            "-c",
            "127.0.0.1",
            "--cluster-username",
            "Administrator",
            "--cluster-password",
            password,
            "--services",
            "data",
            "--cluster-ramsize",
            "512",
        )
        admin(
            "bucket-create",
            "-c",
            "127.0.0.1",
            "-u",
            "Administrator",
            "-p",
            password,
            "--bucket",
            "items",
            "--bucket-type",
            "couchbase",
            "--bucket-ramsize",
            "128",
            "--bucket-replica",
            "0",
            "--wait",
        )
        for i in range(12):
            docker(
                "exec",
                cid,
                "/opt/couchbase/bin/cbc",
                "create",
                "-U",
                "couchbase://127.0.0.1/items",
                "-u",
                "Administrator",
                "-P",
                password,
                "-V",
                '{"id":%d,"label":"ok"}' % i,
                str(i),
            )
        document_copy(
            "couchbase",
            'hosts=["127.0.0.1:11210"]\nbucket="items"\nusername="Administrator"\npassword="${SOURCE_PASSWORD}"',
            "_default",
            'source_namespace="items._default"',
            12,
        )
    finally:
        docker("rm", "-fv", cid)


def kafka():
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        addr = f"127.0.0.1:{s.getsockname()[1]}"
    # Run the broker's external listener at the same advertised and host port.
    broker = docker(
        "run",
        "-d",
        "-p",
        addr + ":9092",
        "-e",
        "KAFKA_NODE_ID=1",
        "-e",
        "KAFKA_PROCESS_ROLES=broker,controller",
        "-e",
        "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,INTERNAL://:9094",
        "-e",
        f"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://{addr},INTERNAL://localhost:9094",
        "-e",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        "-e",
        "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
        "-e",
        "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL",
        "-e",
        "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
        "-e",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
        "apache/kafka:3.9.1",
        timeout=360,
    )
    workers = []
    try:
        wait(lambda: "Kafka Server started" in docker("logs", broker))
        docker(
            "exec",
            broker,
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "localhost:9094",
            "--create",
            "--topic",
            "items",
            "--partitions",
            "3",
            "--replication-factor",
            "1",
        )
        sql((root / "deployment/postgres/worker-epochs.sql").read_text())
        sql("CREATE TABLE kafka_items(id bigint PRIMARY KEY, label text NOT NULL)")
        workspace = f"""
[databases.broker]
engine = "kafka"
hosts = ["{addr}"]
kafka_topic = "items"
[databases.pg]
engine = "postgres"
host = "127.0.0.1"
port = {pg_port}
username = "postgres"
database = "postgres"
password = "${{POSTGRES_PASSWORD}}"
"""
        for n in range(3):
            workspace += f"""
[[jobs]]
job_id = "k{n}"
source_db_id = "broker"
target_db_id = "pg"
checkpoint_path = "k{n}.json"
[jobs.source_options]
partitions = [0,1,2]
partition_workers = 3
partition_index = {n}
[jobs.engine]
target_fencing = true
batch_timeout_ms = 100
batch_size = 10
[jobs.target_options]
auto_create_target = false
[[jobs.mappings]]
source_name = "items"
target_namespace = "public"
target_name = "kafka_items"
key_columns = ["id"]
"""
        (tmp / "pool.toml").write_text(workspace)
        (tmp / "secrets.env").write_text("POSTGRES_PASSWORD=" + env["POSTGRES_PASSWORD"] + "\n")
        cli("metadata", "workspace-import", "--path", "pool.toml")

        def start():
            workers.append(
                sp.Popen(
                    [binary, "kafka-pool", "--source", "broker", "--target", "pg"],
                    cwd=tmp,
                    env=env,
                    stdout=sp.DEVNULL,
                )
            )

        def ownership():
            assert all(p.poll() is None for p in workers), "unexpected pool exit"
            return (
                sql(
                    "SELECT count(*) FROM defnex.run_status WHERE pipeline_id IN ('k0','k1','k2') AND effective_state IN ('running','starting')",
                    "defnex",
                )
                == "3"
            )

        def produce(base):
            data = "".join('%d\t{"id":%d,"label":"ok"}\n' % (i, i) for i in range(base, base + 60))
            docker(
                "exec",
                "-i",
                broker,
                "/opt/kafka/bin/kafka-console-producer.sh",
                "--bootstrap-server",
                "localhost:9094",
                "--topic",
                "items",
                "--property",
                "parse.key=true",
                data=data,
            )
            wait(
                lambda: ownership()
                and sql("SELECT count(*) FROM kafka_items WHERE label='ok'") == str(base + 60)
            )
            print("Kafka verified records", base + 60, flush=True)

        start()
        wait(ownership)
        produce(0)
        wait(
            lambda: sql(
                "SELECT count(*) FROM defnex.checkpoints WHERE pipeline_id IN ('k0','k1','k2')", "defnex"
            )
            == "3"
        )
        start()
        wait(
            lambda: ownership()
            and int(
                sql(
                    "SELECT count(*) FROM defnex.pipeline_runs WHERE pipeline_id IN ('k0','k1','k2')",
                    "defnex",
                )
            )
            > 3
        )
        produce(60)
        latest = "SELECT max(run_id) FROM defnex.pipeline_runs WHERE pipeline_id IN ('k0','k1','k2')"
        before = int(sql(latest, "defnex"))
        old = workers.pop(0)
        old.kill()
        old.wait(timeout=20)
        wait(lambda: ownership() and int(sql(latest, "defnex")) > before)
        produce(120)
        document_copy(
            "kafka", f'brokers=["{addr}"]\ntopic="items"\npartitions=[0,1,2]', "items", "", 180
        )
        assert (
            sql(
                "SELECT count(*) FROM defnex.pipeline_runs WHERE pipeline_id IN ('k0','k1','k2') AND state='error'",
                "defnex",
            )
            == "0"
        )
        print("Kafka join, abrupt owner loss, reassignment and 180 delivered records passed", flush=True)
    finally:
        for proc in workers:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=20)
        docker("rm", "-fv", broker)


def faults():
    """Never fill a host disk. Only the first container has a one-page checkpoint tmpfs."""
    sql((root / "deployment/postgres/transaction-receipts.sql").read_text())
    sql(
        """CREATE TABLE stress_in(id int PRIMARY KEY, n int);
CREATE TABLE stress_out(LIKE stress_in INCLUDING ALL);
CREATE TABLE stress_log(id int PRIMARY KEY);
CREATE FUNCTION check_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO stress_log VALUES(NEW.id); RETURN NEW; END $$;
CREATE TRIGGER once_only AFTER INSERT OR UPDATE ON stress_out FOR EACH ROW WHEN (NEW.n=0) EXECUTE FUNCTION check_insert();
CREATE PUBLICATION stress FOR TABLE stress_in;
SELECT pg_create_logical_replication_slot('stress', 'pgoutput');
INSERT INTO stress_in SELECT i,0 FROM generate_series(1,50) i;"""
    )
    network = "clean-" + secrets.token_hex(8)
    docker("network", "create", "--internal", network)
    containers = []
    try:
        docker("network", "connect", "--alias", "database", network, pg)
        if args.soak_only:
            docker("network", "disconnect", "bridge", pg)
        print(f"Temporary network {network}, PostgreSQL {pg[:12]}", flush=True)
        conn = """
host = "database"
port = 5432
database = "postgres"
username = "postgres"
password = "${POSTGRES_PASSWORD}"
"""

        def create(limited):
            disk = ["--tmpfs", "/limited:rw,size=4096,mode=1777"] if limited else []
            cid = docker(
                "create",
                "--network",
                network,
                "-e",
                "POSTGRES_PASSWORD",
                *disk,
                "--memory",
                "512m",
                "--cpus",
                "1",
                "--log-opt",
                "max-size=5m",
                "--log-opt",
                "max-file=2",
                args.image,
                "run",
                "--config",
                "/tmp/worker.toml",
            )
            containers.append(cid)
            path = tmp / "worker.toml"
            path.write_text(
                f"""
pipeline_id = "stress"
[engine]
preserve_transactions = true
transaction_receipts = true
batch_timeout_ms = 20
max_retries = 0
[checkpoint]
path = "{'/limited' if limited else '/var/lib/defnex'}/stress.json"
[source]
engine = "postgres"
{conn}
slot_name = "stress"
publication_name = "stress"
[target]
engine = "postgres"
{conn}
[[mappings]]
source_namespace = "public"
source_name = "stress_in"
target_namespace = "public"
target_name = "stress_out"
key_columns = ["id"]
"""
            )
            docker("cp", str(path), cid + ":/tmp/worker.toml")
            return cid

        def state(cid):
            return docker("inspect", "-f", "{{.State.Status}}:{{.State.ExitCode}}", cid)

        def advance(n):
            sql(f"UPDATE stress_in SET n={n}")

            def reached():
                if state(worker) != "running:0":
                    raise AssertionError("unexpected worker exit: " + logs(worker))
                return sql(f"SELECT count(*) FROM stress_out WHERE n={n}") == "100"

            wait(reached, 45)

        def logs(cid):
            p = sp.run(
                ["docker", "logs", "--tail", "15", cid],
                stdout=sp.PIPE,
                stderr=sp.STDOUT,
                encoding="utf-8",
                errors="replace",
                timeout=20,
            )
            return p.stdout.replace(env["POSTGRES_PASSWORD"], "***")[-1200:]

        limited = create(True)
        docker("start", limited)
        # Preserve the last valid checkpoint before the tmpfs disappears on exit.
        saved = str(tmp / "stress.json")
        wait(lambda: sql("SELECT count(*) FROM stress_out") == "50")
        # Docker cp reads the container layer and can miss a running tmpfs mount.
        state_args = (
            "exec",
            limited,
            "/usr/local/bin/defnex",
            "checkpoint",
            "inspect",
            "--path",
            "/limited/stress.json",
        )
        wait(lambda: '"batch_seq": 1' in docker(*state_args))
        Path(saved).write_text(docker(*state_args), encoding="utf-8")
        sql("INSERT INTO stress_in SELECT i,0 FROM generate_series(51,100) i")
        wait(lambda: state(limited).startswith("exited:"), 60)
        assert state(limited) != "exited:0" and "No space left" in logs(limited), logs(limited)
        assert sql("SELECT count(*) FROM stress_out") == "100"
        worker = create(False)
        docker("cp", saved, worker + ":/var/lib/defnex/stress.json")
        docker("start", worker)
        advance(1)
        assert sql("SELECT count(*) FROM stress_log") == "100"
        print("Checkpoint ENOSPC, receipt recovery and single application passed", flush=True)
        docker("kill", "--signal=KILL", worker)
        wait(lambda: state(worker) == "exited:137")
        sql("UPDATE stress_in SET n=2")
        wait(
            lambda: sql("SELECT NOT active FROM pg_replication_slots WHERE slot_name='stress'") == "t",
            45,
        )
        docker("start", worker)
        wait(lambda: sql("SELECT count(*) FROM stress_out WHERE n=2") == "100", 45)
        docker("network", "disconnect", network, worker)
        sql("UPDATE stress_in SET n=3")
        time.sleep(2)
        assert sql("SELECT count(*) FROM stress_out WHERE n=3") == "0"
        if state(worker).startswith("running"):
            docker("kill", worker)
        # Wait for the server to notice the silent peer loss before taking its logical slot.
        wait(
            lambda: sql("SELECT NOT active FROM pg_replication_slots WHERE slot_name='stress'") == "t",
            45,
        )
        docker("network", "connect", network, worker)
        docker("start", worker)
        wait(lambda: sql("SELECT count(*) FROM stress_out WHERE n=3") == "100", 45)
        print("Abrupt shutdown, network outage and recovery passed", flush=True)
        started = time.monotonic()
        print(
            f"Soak start {time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime())}, worker {worker[:12]}, requested {args.hours} hours",
            flush=True,
        )
        n = 3
        milestone = 72
        last_progress = started
        previous = started
        while True:
            if args.stop_file and args.stop_file.exists():
                sys.exit("Stopped on request before completing the soak run")
            n += 1
            advance(n)
            now = time.monotonic()
            if now - previous > 90:
                raise TimeoutError("Load generation interrupted for over 90 seconds")
            previous = now
            elapsed = now - started
            if n == 4 or now - last_progress >= 300:
                print(f"Verified {(n-3)*100} updates in {elapsed:.1f} s", flush=True)
                last_progress = now
            if elapsed >= milestone * 3600:
                print(f"{milestone} hours passed with {(n-3)*100} verified updates", flush=True)
                milestone = 168 if milestone == 72 else math.inf
            if elapsed >= args.hours * 3600:
                break
            if args.hours >= 1:
                # Keep long workstation runs bounded at one 100-row transaction every five seconds.
                time.sleep(max(0, started + (n - 3) * 5 - now))
        # Signal while the destination is inside a transaction.
        sql(
            """CREATE FUNCTION delay_write() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM pg_sleep(0.025); RETURN NEW; END $$;
CREATE TRIGGER delay BEFORE UPDATE ON stress_out FOR EACH ROW EXECUTE FUNCTION delay_write();
UPDATE stress_in SET n=-1;"""
        )
        wait(lambda: sql("SELECT count(*)>0 FROM pg_stat_activity WHERE wait_event='PgSleep'") == "t")
        docker("stop", "-t", "30", worker)
        assert state(worker) == "exited:0", logs(worker)
        assert sql("SELECT count(*) FROM stress_out WHERE n=-1") in ("0", "100")
        docker("start", worker)
        wait(lambda: sql("SELECT count(*) FROM stress_out WHERE n=-1") == "100", 45)
        assert sql("SELECT count(*) FROM stress_log") == "100"
        print(
            f"Linux SIGTERM in flight, atomic restart and {(n-3)*100} soak updates in {elapsed:.1f}s passed",
            flush=True,
        )
    finally:
        for cid in containers:
            docker("rm", "-fv", cid)
        docker("network", "disconnect", network, pg)
        docker("network", "rm", network)


with tempfile.TemporaryDirectory() as directory, service(
    "postgres:16-alpine",
    None if args.soak_only else 5432,
    ["-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=defnex", "-e", "DEFNEX_METADATA_PASSWORD"],
    [
        "-c",
        "wal_level=logical",
        "-c",
        "tcp_keepalives_idle=3",
        "-c",
        "tcp_keepalives_interval=2",
        "-c",
        "tcp_keepalives_count=2",
        "-c",
        "wal_sender_timeout=12s",
        "-c",
        "tcp_user_timeout=12000",
        "-c",
        "max_slot_wal_keep_size=256MB",
        "-c",
        "max_wal_size=256MB",
    ],
) as (pg, pg_port):
    tmp = Path(directory)
    env["DEFNEX_METADATA_PORT"] = str(pg_port)
    wait(
        lambda: "accepting connections"
        in docker("exec", pg, "pg_isready", "-h", "127.0.0.1", "-U", "postgres")
    )
    if args.soak_only:
        faults()
        sys.exit(0)
    sql((root / "charts/defnex/files/bootstrap.sql").read_text(), "defnex")
    assert sql("SELECT to_regnamespace('defnex') IS NULL", "defnex") == "t"
    cli("metadata", "init")
    cli("metadata", "init")
    print("Empty PostgreSQL, bootstrap and repeat migration passed", flush=True)
    if args.relational_recovery:
        sql((root / "deployment/postgres/snapshot-parts.sql").read_text(encoding="utf-8"))
        if args.mssql:
            mssql()
        if args.oracle:
            oracle()
        sys.exit(0)
    sp.run(
        [sys.executable, "-B", "scripts/check-snapshot-copy.py", pg, binary],
        env=env,
        check=True,
        cwd=root,
    )
    if args.oracle:
        oracle()
    if args.mssql:
        mssql()
    if args.mongo:
        mongo()
    if args.couchbase:
        couchbase()
    if args.kafka:
        kafka()
        secure_env = env.copy()
        if os.getenv("DEFNEX_TEST_OPENSSL"):
            secure_env["DEFNEX_TEST_OPENSSL"] = os.environ["DEFNEX_TEST_OPENSSL"]
        sp.run(
            [sys.executable, "-B", "scripts/check-kafka-tls.py", pg, binary],
            env=secure_env,
            check=True,
            cwd=root,
        )
    if args.image:
        faults()
    reconcile()
    guards()
