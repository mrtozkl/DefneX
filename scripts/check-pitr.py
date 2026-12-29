"""Exercise the actual PostgreSQL 16 WAL archive and isolated time recovery."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid

if os.environ.get("DEFNEX_TEST_METADATA") != "1" or not __debug__:
    raise SystemExit("Set DEFNEX_TEST_METADATA=1 to create disposable Docker fixtures")
image = "defnex-pitr:local-check"
prefix = "defnex-pitr-" + uuid.uuid4().hex
volumes, containers = [], []
network = "none"
use_s3 = "--s3" in sys.argv
scratch = tempfile.TemporaryDirectory()
certs = Path(scratch.name)


def docker(*args, timeout=90):
    return subprocess.check_output(["docker", *args], text=True, timeout=timeout).strip()


def volume(kind):
    name = prefix + "-" + kind
    assert docker("volume", "create", "--label", "test=" + prefix, name) == name
    volumes.append(name)
    return name


def start(*args):
    name = prefix + "-" + str(len(containers))
    cid = docker("run", "-d", "--name", name, "--network", network, *args)
    containers.append(cid)
    return cid


def sql(cid, query, sock="/var/run/postgresql"):
    return docker("exec", "-u", "postgres", cid, "psql", "-XqAt", "-h", sock, "-U", "postgres",
                  "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", query)


def wait_until(cid, predicate, seconds=90):
    start_time = time.monotonic()
    while time.monotonic() - start_time < seconds:
        if docker("inspect", "-f", "{{.State.Running}}", cid) != "true":
            raise RuntimeError("Fixture exited before recovery")
        if predicate():
            return
        time.sleep(0.5)
    raise TimeoutError("PostgreSQL fixture did not reach the requested state")


def ready(cid, host):
    return subprocess.call(["docker", "exec", cid, "pg_isready", "-q", "-h", host, "-U", "postgres"]) == 0


def s3_repo():
    # No published ports. Use a fresh, private CA for the disposable S3 endpoint.
    global network
    docker("network", "create", "--internal", "--label", "test=" + prefix, prefix)
    network = prefix
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                    "-keyout", "key.pem", "-out", "cert.pem", "-days", "1",
                    "-subj", "/CN=storage.test", "-addext", "subjectAltName=DNS:storage.test"],
                   cwd=certs, check=True, stderr=subprocess.DEVNULL)
    # The image drops privileges to seaweed. Give that user a private tmpfs
    # copy without changing the host temporary directory or key permissions.
    server = start("--network-alias", "storage.test", "-v", f"{certs}:/fixture:ro",
                   "--tmpfs", "/certs:mode=0700", "--entrypoint", "/bin/sh",
                   "chrislusf/seaweedfs@sha256:99e4fa17c0e5e449e75faa67957a6216b4c342f9c5ab868474c25d5f028c3aef",
                   "-ec", 'cp /fixture/cert.pem /fixture/key.pem /certs/; '
                   'chmod 600 /certs/*.pem; chown -R seaweed:seaweed /certs; '
                   'exec /entrypoint.sh "$@"', "pitr-fixture",
                   "server", "-s3", "-master.volumeSizeLimitMB=100", "-s3.port.https=9443",
                   "-s3.cert.file=/certs/cert.pem", "-s3.key.file=/certs/key.pem")
    for _ in range(40):
        attempt = subprocess.run(["docker", "exec", "-i", server, "weed", "shell", "-master=localhost:9333"],
                                 input="s3.bucket.create -name wal-test\ns3.bucket.list\n",
                                 text=True, capture_output=True, timeout=15)
        if attempt.returncode == 0 and "wal-test" in attempt.stdout:
            break
        time.sleep(1)
    else:
        raise RuntimeError("Could not initialize the disposable S3 bucket")
    settings = dict(TYPE="s3", PATH="/dedicated", S3_ENDPOINT="storage.test", S3_BUCKET="wal-test",
                    S3_REGION="us-east-1", S3_URI_STYLE="path", STORAGE_PORT="9443", S3_KEY="fixture",
                    S3_KEY_SECRET="fixture", STORAGE_CA_FILE="/trusted.crt")
    args = ["-v", f"{certs / 'cert.pem'}:/trusted.crt:ro"]
    for key, value in settings.items():
        args.extend(["-e", f"PGBACKREST_REPO1_{key}={value}"])
    return args


def check_compose():
    config = certs / "test.env"
    config.write_text("PGBACKREST_REPO1_S3_KEY_SECRET=fixture\n", encoding="ascii")
    env = {k: v for k, v in os.environ.items() if not k.startswith("DEFNEX_")}
    env.update(DEFNEX_POSTGRES_PASSWORD="fixture", DEFNEX_METADATA_PASSWORD="metadata",
               DEFNEX_UI_PASSWORD="ui", DEFNEX_UI_ROLES='{"local:admin":"admin"}', DEFNEX_RECOVERY_PASSWORD="recovery",
               DEFNEX_BACKUP_S3_BUCKET="logical", DEFNEX_PITR_ENV_FILE=str(config))
    raw = subprocess.check_output(["docker", "compose", "--env-file", str(config), "-f", "compose.metadata.yaml",
                                   "-f", "compose.pitr.yaml", "--profile", "backup", "config", "--format", "json"],
                                  env=env, text=True)
    services = json.loads(raw)["services"]
    assert {"metadata", "pitr-egress"} <= services["metadata"]["networks"].keys()
    for name, service in services.items():
        values = service.get("environment", {})
        assert ("PGBACKREST_REPO1_S3_KEY_SECRET" in values) == (name in ("metadata", "pitr-backup"))
        assert ("DEFNEX_RECOVERY_PASSWORD" in values) == (name == "backup")
        assert ("DEFNEX_BACKUP_S3_BUCKET" in values) == (name == "backup")
    assert services["metadata"]["command"].count("archive_mode=on") == 1
    config.unlink()


try:
    check_compose()
    data, sock = volume("data"), volume("socket")
    if use_s3:
        mount = restore_mount = s3_repo()
    else:
        repo = volume("repo")
        mount = ["-v", repo + ":/defnex-pitr"]
        restore_mount = ["-v", repo + ":/defnex-pitr:ro"]
        docker("run", "--rm", "--network", "none", *mount,
               "--entrypoint", "chown", image, "postgres:postgres", "/defnex-pitr")
    primary = start(*mount, "-v", data + ":/var/lib/postgresql/data",
                    "-v", sock + ":/var/run/postgresql", "-e", "POSTGRES_PASSWORD=" + uuid.uuid4().hex,
                    image, "postgres", "-c", "archive_mode=on", "-c", "archive_timeout=60s",
                    "-c", "archive_command=pgbackrest --stanza=defnex archive-push %p")
    wait_until(primary, lambda: ready(primary, "127.0.0.1"))
    sql(primary, "CREATE TABLE markers(value text); INSERT INTO markers VALUES ('base')")
    job = start(*mount, "-v", data + ":/var/lib/postgresql/data:ro",
                "-v", sock + ":/var/run/postgresql:ro", "-u", "postgres",
                "--entrypoint", "defnex-pitr", image, "backup")
    assert docker("wait", job, timeout=180) == "0"
    info = json.loads(docker("exec", "-u", "postgres", primary, "pgbackrest", "--stanza=defnex", "--output=json", "info"))
    label = info[0]["backup"][-1]["label"]
    sql(primary, "INSERT INTO markers VALUES ('before')")
    target = sql(primary, """SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI:SS.US') || '+00'""")
    sql(primary, "INSERT INTO markers VALUES ('after')")
    wal = sql(primary, "SELECT pg_walfile_name(pg_current_wal_lsn())")
    sql(primary, "SELECT pg_switch_wal()")
    wait_until(primary, lambda: sql(primary, "SELECT last_archived_wal >= '" + wal + "' FROM pg_stat_archiver") == "t")
    assert sql(primary, "SELECT count(*) FROM markers") == "3"
    started = time.monotonic()
    recovered = start(*restore_mount, "--tmpfs", "/recovery:uid=70,gid=70,mode=0700",
                      "-u", "postgres", "--entrypoint", "defnex-pitr", image, "recover", label, target)
    socket = "/recovery/socket"
    wait_until(recovered, lambda: ready(recovered, socket) and sql(
        recovered, "SELECT pg_is_in_recovery() AND pg_get_wal_replay_pause_state()='paused'", socket) == "t")
    assert sql(recovered, "SELECT string_agg(value,',' ORDER BY value) FROM markers", socket) == "base,before"
    assert sql(recovered, "SHOW archive_mode", socket) == "off"
    print(f"PITR paused at {target}. All pre-target markers recovered, later commit excluded. "
          f"Time to paused read access {time.monotonic() - started:.1f}s.")
except Exception:
    for cid in containers:
        subprocess.run(["docker", "logs", "--tail", "10", cid])
    raise
finally:
    for cid in reversed(containers):
        subprocess.run(["docker", "rm", "-fv", cid], stdout=subprocess.DEVNULL)
    for name in volumes:
        if docker("volume", "inspect", "--format", '{{index .Labels "test"}}', name) == prefix:
            docker("volume", "rm", name)
    if network == prefix and docker("network", "inspect", "--format", '{{index .Labels "test"}}', network) == prefix:
        docker("network", "rm", network)
    scratch.cleanup()
