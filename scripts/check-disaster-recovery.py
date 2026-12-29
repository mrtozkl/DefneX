"""Measure management recovery across two disposable servers and an S3 test bucket."""
from contextlib import contextmanager
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time


if not __debug__ or os.getenv("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 2:
    sys.exit("Run against the disposable CI fixtures with assertions enabled")
s3 = os.environ["DEFNEX_TEST_S3_ENDPOINT"]
assert re.fullmatch(r"127\.0\.0\.1:[0-9]+", s3)
binary = str(Path(sys.argv[1]).resolve(strict=True))
bootstrap = Path("charts/defnex/files/bootstrap.sql").resolve(strict=True)
base = {k: v for k, v in os.environ.items() if not k.startswith(("DEFNEX_", "PG"))}
if "DEFNEX_PG_BIN" in os.environ:
    base["DEFNEX_PG_BIN"] = os.environ["DEFNEX_PG_BIN"]
bucket = "dr-" + secrets.token_hex(12)
base.update(DEFNEX_BACKUP_S3_ENDPOINT="http://" + s3, DEFNEX_BACKUP_S3_ALLOW_HTTP="true",
            DEFNEX_BACKUP_S3_BUCKET=bucket, DEFNEX_BACKUP_S3_ACCESS_KEY_ID="test",
            DEFNEX_BACKUP_S3_SECRET_ACCESS_KEY=secrets.token_hex(24))


def docker(*args, env=None, data=None):
    return subprocess.check_output(["docker", *args], env=env, input=data,
                                   text=True, timeout=60).strip()


@contextmanager
def server():
    # The test never accepts an existing PostgreSQL URL, name or container ID.
    password = secrets.token_hex(24)
    cid = docker("run", "-d", "--pull=never", "--publish", "127.0.0.1::5432",
                 "-e", "POSTGRES_DB=defnex", "-e", "POSTGRES_PASSWORD",
                 "-e", "DEFNEX_METADATA_PASSWORD", "-v",
                 f"{bootstrap}:/docker-entrypoint-initdb.d/01.sql:ro", "postgres:16-alpine",
                 env=dict(base, POSTGRES_PASSWORD=secrets.token_hex(24), DEFNEX_METADATA_PASSWORD=password))
    assert re.fullmatch(r"[0-9a-f]{64}", cid)
    try:
        endpoint = docker("port", cid, "5432/tcp")
        assert re.fullmatch(r"127\.0\.0\.1:[0-9]+", endpoint)
        docker("exec", cid, "sh", "-c",
               "until pg_isready -q -h 127.0.0.1 -U defnex -d defnex; do sleep 1; done")
        env = dict(base, DEFNEX_METADATA_HOST="127.0.0.1", DEFNEX_METADATA_TLS="false",
                   DEFNEX_METADATA_PORT=endpoint.split(":")[1], DEFNEX_METADATA_PASSWORD=password)
        yield cid, env
    finally:
        docker("rm", "-fv", cid)


def sql(cid, statement):
    return docker("exec", "-i", cid, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                  "-U", "defnex", "-d", "defnex", data=statement)


def cli(env, *args):
    result = subprocess.run([binary, "metadata", *args], env=env, capture_output=True, timeout=120)
    for key in ("DEFNEX_METADATA_PASSWORD", "DEFNEX_BACKUP_S3_SECRET_ACCESS_KEY"):
        assert env[key].encode() not in result.stderr + result.stdout
    if result.returncode:
        sys.exit(result.stderr.decode(errors="replace"))
    if args != ("init",):
        return json.loads(result.stdout)


def hold(env, version, ref):
    cli(env, "retention", "cleanup", "hold", "--expected-version", str(version),
        "--scope", "job", "--job", "orders", "--case-ref", ref)


def read_holds(env):
    cleanup = cli(env, "retention", "status")["cleanup"]
    return cleanup["version"], sorted(row["case_ref"] for row in cleanup["holds"])


conn = http.client.HTTPConnection(s3, timeout=15)
try:
    conn.request("PUT", "/" + bucket, body=b"")
    assert conn.getresponse().status in (200, 201, 204)
finally:
    conn.close()

cursor = Path("crates/replicator-cli/tests/fixtures/orders-v1.json").read_text().strip()
with server() as (primary, writer):
    cli(writer, "init")
    sql(primary, f"""INSERT INTO defnex.pipelines(pipeline_id) VALUES ('orders');
        INSERT INTO defnex.checkpoints(pipeline_id,batch_seq,payload)
        VALUES ('orders',17,$cp${cursor}$cp$);
        UPDATE defnex.governance_policy SET dual_approval=true,required_masks=ARRAY['email'];
        INSERT INTO defnex.pending_approvals(operation,resource,revision,requested_by)
        VALUES ('reset','orders','old','local:reviewer');""")
    # Conservative upper bound includes the first marker's round trip.
    last_point = time.monotonic()
    hold(writer, 1, "DR-001")
    receipt = cli(writer, "backup", "run")
    assert receipt["verified"] and re.fullmatch("[0-9a-f]{64}", receipt["id"])
    hold(writer, 2, "DR-002")
    assert read_holds(writer)[1] == ["DR-001", "DR-002"]
    outage = time.monotonic()
    # Exiting this context destroys only the test's source instance and volume.

with server() as (replacement, recovery):
    assert replacement != primary
    assert sql(replacement, "SELECT to_regnamespace('defnex') IS NULL") == "t"
    assert cli(recovery, "backup", "verify", "--id", receipt["id"]) == receipt
    restored = cli(recovery, "backup", "restore", "--id", receipt["id"],
                   "--confirm-empty-database", "defnex")
    assert restored["restored"] and not restored["schedules_enabled"]
    assert cli(recovery, "checkpoint", "--job", "orders") == json.loads(cursor)
    version, markers = read_holds(recovery)
    assert markers == ["DR-001"]
    assert sql(replacement, "SELECT dual_approval,required_masks[1] FROM defnex.governance_policy") == "t|email"
    for table in ("ui_sessions", "login_windows", "pending_approvals"):
        assert sql(replacement, f"SELECT count(*) FROM defnex.{table}") == "0"
    hold(recovery, version, "DR-003")
    assert read_holds(recovery)[1] == ["DR-001", "DR-003"]
    resumed = time.monotonic()
    print(json.dumps(dict(test="management-logical-recovery", source_removed=True,
                          restored_checkpoint=17, last_recovered="DR-001", lost_test_writes=1,
                          first_confirmed_write="DR-003", backup_bytes=receipt["bytes"],
                          recovery_point_age_upper_bound_seconds=round(outage - last_point, 3),
                          time_to_confirmed_write_seconds=round(resumed - outage, 3))))
