"""Optional SQL Server and Oracle recovery drills for the clean-install fixture."""
from pathlib import Path
import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor


def source_recovery(engine, port, command, tmp, binary, env, pg_port, sql, wait):
    oracle = engine == "oracle"
    job = "in_" + engine
    schema, username = ("C##DX", "C##DX") if oracle else ("dbo", "dx_reader")
    result = Path(tmp) / (job + ".json")
    password = env["SOURCE_PASSWORD"]
    if oracle:
        def source(statement):
            return command("ALTER SESSION SET CONTAINER=CDB$ROOT;\n" + statement)

        start = source(f"""ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
CREATE USER C##DX IDENTIFIED BY "{password}" CONTAINER=ALL;
GRANT CREATE SESSION, LOGMINING, SELECT_CATALOG_ROLE, EXECUTE_CATALOG_ROLE TO C##DX CONTAINER=ALL;
ALTER USER C##DX QUOTA 5M ON USERS;
CREATE TABLE C##DX.DX_A(ID NUMBER(10) PRIMARY KEY);
CREATE TABLE C##DX.DX_B(ID NUMBER(10) PRIMARY KEY);
CREATE TABLE C##DX.DX_GATE(ID NUMBER(10) PRIMARY KEY);
ALTER SYSTEM SWITCH LOGFILE;
SELECT 'cursor-'||TO_CHAR(current_scn) FROM v$database;""")
        scn = re.search(r"cursor-(\d+)", start)[1]
        settings = f"""service_name="FREE"
schemas=["C##DX"]
tables=["DX_A","DX_B"]
start_scn={scn}
committed_data_only=true"""
    else:
        def source(statement):
            return command("USE fixture;\n" + statement)

        source(f"""CREATE LOGIN dx_reader WITH PASSWORD='{password}';
CREATE USER dx_reader FOR LOGIN dx_reader;
CREATE TABLE dbo.dx_a(id int PRIMARY KEY);
CREATE TABLE dbo.dx_b(id int PRIMARY KEY);
CREATE TABLE dbo.dx_gate(id int PRIMARY KEY);
EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'dx_a', @role_name=NULL;
EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'dx_b', @role_name=NULL;
GRANT SELECT ON dbo.dx_a TO dx_reader;
GRANT SELECT ON dbo.dx_b TO dx_reader;
GRANT SELECT ON SCHEMA::cdc TO dx_reader;""")
        settings = """database="fixture"
capture_instances=["dbo_dx_a","dbo_dx_b"]
trust_server_certificate=true"""

    def transaction(i, pause=False):
        a = f"INSERT INTO {schema}.dx_a VALUES ({i});"
        b = f"INSERT INTO {schema}.dx_b VALUES ({i});"
        if oracle:
            delay = """DECLARE n int;
BEGIN FOR i IN 1..90 LOOP
  SELECT COUNT(*) INTO n FROM C##DX.DX_GATE;
  IF n=1 THEN RETURN; END IF;
  DBMS_SESSION.SLEEP(0.5);
END LOOP;
RAISE_APPLICATION_ERROR(-20001,'test gate timeout');
END;
/""" if pause else ""
            source(f"{a}\n{b}\n{delay}\nCOMMIT;")
        else:
            delay = """DECLARE @tries int=0;
WHILE NOT EXISTS(SELECT * FROM dbo.dx_gate)
BEGIN
    IF @tries > 90 THROW 51000, 'test gate timeout', 1;
    WAITFOR DELAY '00:00:00.500';
    SET @tries = @tries+1;
END;""" if pause else ""
            source(f"BEGIN TRAN; {a} {b} {delay} COMMIT;")

    sql(f"""CREATE TABLE {job}_a(id int PRIMARY KEY);
CREATE TABLE {job}_b(id int PRIMARY KEY, CONSTRAINT blocked CHECK(id<>2));
CREATE TABLE {job}_audit(id int, xid bigint);
CREATE FUNCTION {job}_mark() RETURNS trigger LANGUAGE plpgsql AS $body$
BEGIN INSERT INTO {job}_audit VALUES(NEW.id,txid_current()); RETURN NEW; END $body$;
CREATE TRIGGER changed AFTER INSERT OR UPDATE ON {job}_a FOR EACH ROW EXECUTE FUNCTION {job}_mark();
CREATE TRIGGER changed AFTER INSERT OR UPDATE ON {job}_b FOR EACH ROW EXECUTE FUNCTION {job}_mark();""")
    config = f"""pipeline_id="{job}"
[engine]
snapshot_mode="cdc_only"
preserve_transactions=true
batch_size=1
max_retries=0
batch_timeout_ms=150
[checkpoint]
path="{job}.json"
[source]
engine="{engine}"
host="127.0.0.1"
port={port}
username="{username}"
password="${{SOURCE_PASSWORD}}"
poll_interval_ms=300
{settings}
[target]
engine="postgres"
host="127.0.0.1"
port={pg_port}
database="postgres"
username="postgres"
password="${{POSTGRES_PASSWORD}}"
auto_create_target=false
"""
    for suffix in ("a", "b"):
        name = ("dx_" + suffix).upper() if oracle else "dx_" + suffix
        key = "ID" if oracle else "id"
        config += f"""[[mappings]]
source_namespace="{schema}"
source_name="{name}"
target_namespace="public"
target_name="{job}_{suffix}"
key_columns=["{key}"]
"""
        if oracle:
            config += 'column_renames={ ID="id" }\n'
    path = Path(tmp) / (job + ".toml")
    path.write_text(config)
    worker_env = {k: v for k, v in env.items() if not k.startswith("DEFNEX_METADATA")}
    args = [binary, "run", "--config", str(path)]

    def worker(success):
        r = subprocess.run([*args, "--max-batches", "1"], cwd=tmp, env=worker_env,
                           capture_output=True, text=True, timeout=55)
        msg = (r.stdout + r.stderr).replace(password, "***").replace(env["POSTGRES_PASSWORD"], "***")
        assert (r.returncode == 0) == success, msg[-750:]
        if not success:
            assert "blocked" in msg, msg[-750:]

    def applied(expected):
        assert sql(f"SELECT array_agg(id ORDER BY id) FROM {job}_a") == expected
        assert sql(f"SELECT array_agg(id ORDER BY id) FROM {job}_b") == expected
        assert sql(f"SELECT count(*) FROM (SELECT id FROM {job}_audit GROUP BY id HAVING "
                   "count(*)<>2 OR count(DISTINCT xid)<>1) q") == "0"

    transaction(1)
    if not oracle:
        wait(lambda: "captured" in source("IF EXISTS (SELECT id FROM cdc.dbo_dx_a_CT WHERE id=1) "
                                        "AND EXISTS (SELECT id FROM cdc.dbo_dx_b_CT WHERE id=1) "
                                        "SELECT 'captured';"), 80)
    worker(True)
    applied("{1}")
    before = result.read_bytes()
    proc = subprocess.Popen(args, cwd=tmp, env=worker_env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(transaction, 2, True)
            query = ("SELECT 'open-tx' FROM v$locked_object l JOIN dba_objects o ON "
                     "l.object_id=o.object_id WHERE owner='C##DX' AND object_name='DX_B';"
                     if oracle else "IF EXISTS(SELECT id FROM dbo.dx_b WITH(NOLOCK) WHERE id=2) SELECT 'open-tx';")
            try:
                wait(lambda: "open-tx" in source(query), 18)
                time.sleep(1)
                applied("{1}")
                assert not pending.done(), "Transaction unexpectedly closed"
                if proc.poll() is not None:
                    raise AssertionError(proc.stderr.read().decode(errors="replace").replace(password, "***")[-550:])
                proc.kill()
                proc.wait(timeout=10)
            finally:
                source(f"INSERT INTO {schema}.dx_gate VALUES(1);" + ("\nCOMMIT;" if oracle else ""))
            pending.result(timeout=25)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)
    assert result.read_bytes() == before
    worker(False)
    applied("{1}")
    assert result.read_bytes() == before
    sql(f"ALTER TABLE {job}_b DROP CONSTRAINT blocked")
    worker(True)
    applied("{1,2}")
    assert result.read_bytes() != before
    transaction(3)
    worker(True)
    applied("{1,2,3}")
    print(engine, "open transaction interruption, atomic rollback, checkpoint and restart passed", flush=True)
