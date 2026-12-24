"""PostgreSQL CDC regression in the disposable PostgreSQL 16 CI container."""
import os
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
sql(Path("deployment/postgres/transaction-receipts.sql").read_text(encoding="utf-8"))
sql(f"""
CREATE ROLE cdc_fixture LOGIN REPLICATION PASSWORD '{password}';
GRANT USAGE ON SCHEMA defnex_control TO cdc_fixture;
GRANT SELECT, INSERT ON defnex_control.source_relations TO cdc_fixture;
GRANT SELECT, INSERT, UPDATE ON defnex_control.transaction_receipts TO cdc_fixture;
CREATE TABLE incoming(id integer PRIMARY KEY);
CREATE TABLE outgoing(id integer PRIMARY KEY, CONSTRAINT reject_second CHECK (id <> 2));
CREATE TABLE write_log(id int);
CREATE FUNCTION log_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO write_log VALUES (NEW.id); RETURN NEW; END $$;
CREATE TRIGGER attempt BEFORE INSERT ON outgoing FOR EACH ROW EXECUTE FUNCTION log_attempt();
GRANT INSERT ON write_log TO cdc_fixture;
GRANT SELECT ON incoming TO cdc_fixture;
GRANT SELECT, INSERT, UPDATE, DELETE ON outgoing TO cdc_fixture;
CREATE PUBLICATION cdc_fixture FOR TABLE incoming;
SELECT pg_create_logical_replication_slot('cdc_fixture', 'pgoutput');
BEGIN;
INSERT INTO incoming VALUES (1), (2), (3);
COMMIT;
INSERT INTO incoming VALUES (4);
""")

# Write both commits before the first connection. The first commit spans several SQL
# statements at the destination. A failure in statement two must roll back statement one.
with tempfile.TemporaryDirectory() as tmp:
    env = {k: v for k, v in os.environ.items() if not k.startswith("DEFNEX_")}
    env["CDC_FIXTURE_PASSWORD"] = password
    conn = f"""
host = "127.0.0.1"
port = {endpoint.split(':')[1]}
database = "postgres"
username = "cdc_fixture"
password = "${{CDC_FIXTURE_PASSWORD}}"
"""
    pipeline = Path(tmp, "pipeline.toml")
    scratch = Path(tmp, "spool")
    scratch.mkdir()
    config = f"""
pipeline_id = "atomic"
[engine]
preserve_transactions = true
transaction_receipts = true
transaction_spool_bytes = 262144
transaction_spool_dir = "spool"
max_batch_bytes = 384
batch_size = 1
channel_capacity = 1
batch_timeout_ms = 1
max_retries = 0
[checkpoint]
path = "state/atomic.json"
[source]
engine = "postgres"
{conn}
slot_name = "cdc_fixture"
publication_name = "cdc_fixture"
create_slot_if_missing = true
[target]
engine = "postgres"
{conn}
max_params_per_stmt = 1
[[mappings]]
source_namespace = "public"
source_name = "incoming"
target_namespace = "public"
target_name = "outgoing"
key_columns = ["id"]
"""

    command = [str(Path(binary).resolve()), "run", "--config", "pipeline.toml", "--once"]

    def run(success, expected=None):
        result = subprocess.run(command,
                                cwd=tmp, env=env, capture_output=True, text=True, timeout=25)
        if (result.returncode == 0) != success or (expected and expected not in result.stderr):
            raise AssertionError((result.stdout + result.stderr).replace(password, "[redacted]")[-1000:])

    pipeline.write_text(config.replace("262144","32"), encoding="utf-8")
    run(False, "transaction_spool_bytes")
    assert not list(scratch.iterdir())
    assert not Path(tmp, "state/atomic.json").exists()
    pipeline.write_text(config, encoding="utf-8")
    before = sql("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='cdc_fixture'")
    run(False)
    assert not list(scratch.iterdir())
    assert sql("SELECT count(*) FROM outgoing") == "0"
    assert sql("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='cdc_fixture'") == before
    assert not Path(tmp, "state/atomic.json").exists()
    assert sql("SELECT count(*) FROM defnex_control.transaction_receipts") == "0"
    sql("ALTER TABLE outgoing DROP CONSTRAINT reject_second")
    # Block the target write after checkpoint loading, then make the checkpoint path
    # unusable for this attempt. No fault hooks are needed in the production binary.
    lock = subprocess.Popen(["docker", "exec", "-i", container, "psql", "-XqAt", "-U", "postgres"],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        lock.stdin.write("BEGIN; LOCK TABLE outgoing IN ACCESS EXCLUSIVE MODE; SELECT 'locked';\n")
        lock.stdin.flush()
        assert lock.stdout.readline().strip() == "locked"
        attempt = subprocess.Popen(command, cwd=tmp, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            for _ in range(50):
                if sql("SELECT count(*) FROM pg_stat_activity WHERE usename='cdc_fixture' AND wait_event_type='Lock'") == "1":
                    break
                assert attempt.poll() is None
                time.sleep(0.1)
            else:
                raise AssertionError("target did not block on the fixture lock")
            obstacle = Path(tmp, "state/atomic.json")
            obstacle.mkdir(parents=True)
            lock.communicate("ROLLBACK;\n", timeout=10)
            attempt.communicate(timeout=20)
            assert attempt.returncode != 0
            obstacle.rmdir()
        finally:
            if attempt.poll() is None:
                attempt.kill()
                attempt.wait()
    finally:
        if lock.poll() is None:
            lock.communicate("ROLLBACK;\n", timeout=10)
    assert sql("SELECT count(*) FROM defnex_control.transaction_receipts") == "1"
    assert sql("SELECT count(*) FROM write_log") == "3"
    assert sql("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='cdc_fixture'") == before
    pipeline.write_text(config.replace('target_name = "outgoing"', 'target_name = "changed"'), encoding="utf-8")
    run(False, "differs from its target receipt")
    assert not Path(tmp, "state/atomic.json").exists()
    # Recover using a different chunk size. The digest covers records in source order.
    pipeline.write_text(config.replace("max_batch_bytes = 384", "max_batch_bytes = 4096"), encoding="utf-8")
    run(True)
    assert sql("SELECT count(*) FROM write_log") == "3"
    assert not list(scratch.iterdir())
    assert sql("SELECT array_agg(id ORDER BY id) FROM outgoing") == "{1,2,3}"
    run(True)
    assert sql("SELECT array_agg(id ORDER BY id) FROM outgoing") == "{1,2,3,4}"
    assert sql("SELECT count(*) FROM write_log") == "4"
    saved = Path(tmp, "state/atomic.json").read_bytes()
    # All four source rows have been applied. In this disposable fixture only,
    # move past the last commit so the new decoder cannot see the old Relation.
    # This forces the target-side baseline check rather than the in-stream one.
    sql("SELECT pg_replication_slot_advance('cdc_fixture',pg_current_wal_lsn())")
    sql("ALTER TABLE incoming ADD COLUMN note text; ALTER TABLE outgoing ADD COLUMN note text; INSERT INTO incoming VALUES (5, 'new')")
    run(False, "source layout changed")
    assert Path(tmp, "state/atomic.json").read_bytes() == saved
    assert sql("SELECT count(*) FROM write_log") == "4"
    sql("SELECT pg_drop_replication_slot('cdc_fixture')")
    run(False)
    assert sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='cdc_fixture'") == "0"
    sql("SELECT pg_create_logical_replication_slot('move_fixture','pgoutput'); UPDATE incoming SET id=55 WHERE id=5")
    move_config = config.replace('pipeline_id = "atomic"', 'pipeline_id = "move"').replace(
        'slot_name = "cdc_fixture"', 'slot_name = "move_fixture"').replace("state/atomic.json", "state/move.json")
    pipeline.write_text(move_config, encoding="utf-8")
    run(False, "replica key changed")
    assert not Path(tmp, "state/move.json").exists()
    assert sql("SELECT count(*) FROM write_log") == "4"

    # A separate slot and pipeline exercise encrypted quarantine and
    # manual recovery independently of the atomic transaction mode.
    sql("""
    ALTER TABLE outgoing ADD CONSTRAINT reject_bad CHECK (id < 6);
    SELECT pg_create_logical_replication_slot('dlq_fixture','pgoutput');
    INSERT INTO incoming VALUES (6,'private-one'), (7,'private-two');
    """)
    dlq_config = config.replace('pipeline_id = "atomic"', 'pipeline_id = "quarantine"').replace(
        'slot_name = "cdc_fixture"', 'slot_name = "dlq_fixture"').replace("state/atomic.json", "state/dlq.json")
    dlq_config = dlq_config[:dlq_config.index("preserve_transactions")] + dlq_config[dlq_config.index("batch_size ="):]
    dlq_config = dlq_config.replace("[checkpoint]", '[engine.dlq]\nenabled = true\npath = "queue"\n[checkpoint]')
    pipeline.write_text(dlq_config, encoding="utf-8")
    env.pop("DEFNEX_DLQ_KEY", None)
    run(False)
    assert not Path(tmp,"state/dlq.json").exists()
    env["DEFNEX_DLQ_KEY"] = secrets.token_hex(32)
    run(True)
    run(True)
    records = list(Path(tmp, "queue").glob("*.dlq"))
    assert len(records) == 2
    assert all(b"private-" not in r.read_bytes() for r in records)

    def dlq(*args, fail=False):
        result = subprocess.run([str(Path(binary).resolve()), "dlq", "--config", "pipeline.toml", *args],
                                cwd=tmp, env=env, text=True, capture_output=True, timeout=20)
        assert "private-" not in result.stdout + result.stderr
        assert (result.returncode != 0) == fail, result.stderr
        if not fail:
            return json.loads(result.stdout)

    first, second = dlq("inspect")["records"]
    dlq("replay", "--confirm-id", second["id"], fail=True)
    dlq("replay", "--confirm-id", first["id"], fail=True)
    uncertain = dlq("inspect")["records"][0]
    assert uncertain["state"] == "uncertain"
    assert sql("SELECT count(*) FROM outgoing WHERE id>=6") == "0"
    sql("ALTER TABLE outgoing DROP CONSTRAINT reject_bad")
    new = dlq("resolve", "--confirm-id", uncertain["id"], "--outcome", "retry")
    dlq("replay", "--confirm-id", first["id"], fail=True)
    assert dlq("replay", "--confirm-id", new["id"])["state"] == "applied"
    assert dlq("replay", "--confirm-id", second["id"])["state"] == "applied"
    assert sql("SELECT array_agg(note ORDER BY id) FROM outgoing WHERE id>=6") == "{private-one,private-two}"
    assert dlq("prune", "--older-than-days", "1", "--execute")["eligible"] == 0
    key = env["DEFNEX_DLQ_KEY"]
    env["DEFNEX_DLQ_KEY"] = secrets.token_hex(32)
    dlq("inspect", fail=True)
    env["DEFNEX_DLQ_KEY"] = key
    damaged = records[0].read_bytes()
    records[0].write_bytes(damaged[:-1])
    dlq("inspect", fail=True)
print("PostgreSQL spill, rollback, lost-checkpoint replay, schema drift and encrypted DLQ recovery passed")
