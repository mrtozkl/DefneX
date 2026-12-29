"""Check both secret protocols against loopback fixtures and a disposable PostgreSQL."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from urllib.request import urlopen
from urllib.parse import parse_qs, urlsplit

from vault_fixture import vault_server

if os.getenv("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 3 or not __debug__:
    sys.exit("Requires a disposable PostgreSQL fixture")
container, binary = sys.argv[1:]
assert re.fullmatch("[0-9a-f]{64}", container)
endpoint = subprocess.check_output(["docker", "port", container, "5432/tcp"], text=True).strip()
assert re.fullmatch(r"127\.0\.0\.1:\d+", endpoint)
port = endpoint.split(":")[1]
db = "bindings_" + secrets.token_hex(8)
role = "reader_" + secrets.token_hex(8)
password = secrets.token_hex(24)
credential = secrets.token_hex(24)
calls = []
deny = False


def sql(stmt):
    return subprocess.check_output(["docker", "exec", "-i", container, "psql", "-U", "postgres",
                                    "-d", db, "-XqAt", "-v", "ON_ERROR_STOP=1"],
                                   input=stmt.encode()).decode()


class Fixture(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/v1/kv/data/replication/source":
            assert self.headers["X-Vault-Token"] == credential
            calls.append("vault")
            result = {"data": {"data": {"user": role, "password": password}}}
        elif url.path == "/secretsmanager/get":
            assert self.headers["X-Aws-Parameters-Secrets-Token"] == credential
            assert parse_qs(url.query) == {"secretId": ["replication/target"], "refreshNow": ["true"]}
            calls.append("aws")
            result = {"SecretString": json.dumps({"password": password})}
        else:
            self.send_error(404)
            return
        self.send_response(403 if deny else 200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(result).encode())


subprocess.check_call(["docker", "exec", container, "createdb", "-U", "postgres", "-O", "defnex", db])
sql(f"""CREATE ROLE {role} LOGIN REPLICATION PASSWORD '{password}';
CREATE TABLE orders (id integer PRIMARY KEY, note text);
CREATE TABLE sales (id integer PRIMARY KEY, note text);
INSERT INTO orders VALUES (1, 'replicated');
INSERT INTO sales SELECT * FROM orders;
GRANT SELECT,UPDATE ON orders,sales TO {role};
GRANT INSERT,DELETE ON sales TO {role};
CREATE PUBLICATION orders_pub FOR TABLE orders;
CREATE TABLE applications (id integer, writer integer);
GRANT INSERT ON applications TO {role};
CREATE FUNCTION record_application() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id = 5 THEN PERFORM pg_sleep(4); END IF;
    INSERT INTO applications VALUES (NEW.id, pg_backend_pid());
    RETURN NEW;
END $$;
CREATE TRIGGER record_write BEFORE INSERT ON sales FOR EACH ROW EXECUTE FUNCTION record_application();
""")
sql(Path("deployment/postgres/worker-epochs.sql").read_text(encoding="utf-8"))
sql(f"""GRANT USAGE ON SCHEMA defnex_control TO {role};
GRANT SELECT, INSERT, UPDATE ON defnex_control.worker_epochs TO {role};""")
with tempfile.TemporaryDirectory() as temp, vault_server(Path(temp).absolute()) as live:
    root = Path(temp).absolute()
    cert, key = root / "cert.pem", root / "key.pem"
    subprocess.run([os.getenv("DEFNEX_TEST_OPENSSL", "openssl"), "req", "-x509", "-newkey", "rsa:2048",
                    "-nodes", "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", key, "-out", cert], check=True, capture_output=True)
    vault = ThreadingHTTPServer(("127.0.0.1", 0), Fixture)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    vault.socket = tls.wrap_socket(vault.socket, server_side=True)
    aws = ThreadingHTTPServer(("127.0.0.1", 0), Fixture)
    for server in [vault, aws]:
        threading.Thread(target=server.serve_forever, daemon=True).start()
    tok = root / "token"
    tok.write_text(credential)
    bindings = {
        "SRC_USER": dict(provider="vault", mount="kv", path="replication/source", field="user"),
        "SRC_PASS": dict(provider="vault", mount="kv", path="replication/source", field="password"),
        "DST_PASS": dict(provider="aws", secret_id="replication/target", field="password"),
    }
    env = {k: v for k, v in os.environ.items() if not k.startswith("DEFNEX_")}
    env.update(DEFNEX_METADATA_HOST="127.0.0.1", DEFNEX_METADATA_PORT=port, DEFNEX_METADATA_DATABASE=db,
               DEFNEX_METADATA_PASSWORD=os.environ["DEFNEX_METADATA_PASSWORD"], DEFNEX_METADATA_TLS="false",
               DEFNEX_SECRET_BINDINGS=json.dumps(bindings), DEFNEX_AWS_AGENT_PORT=str(aws.server_port),
               DEFNEX_AWS_AGENT_TOKEN_FILE=str(tok), DEFNEX_VAULT_TOKEN_FILE=str(tok),
               DEFNEX_VAULT_ADDR=f"https://127.0.0.1:{vault.server_port}", DEFNEX_VAULT_CA_FILE=str(cert))
    vault_file = root / "source-token"
    expected_calls = ["aws"] if live else ["vault", "aws"]
    if live:
        live.publish(role, password)
        source_token = live.issue()
        vault_file.write_text(source_token)
        env.update(DEFNEX_VAULT_TOKEN_FILE=str(vault_file), DEFNEX_VAULT_ADDR=live.url,
                   DEFNEX_VAULT_CA_FILE=str(live.cert))
    ws = root / "workspace.toml"
    local = root / "secrets.env"
    ws.write_text(f"""
[databases.a]
engine="postgres"
host="127.0.0.1"
port={port}
database="{db}"
username="${{external:SRC_USER}}"
password="${{external:SRC_PASS}}"
[databases.b]
engine="postgres"
host="127.0.0.1"
port={port}
database="{db}"
username="{role}"
password="${{external:DST_PASS}}"
[[jobs]]
job_id="orders"
source_db_id="a"
target_db_id="b"
checkpoint_path="orders.json"
[jobs.engine]
snapshot_mode="cdc_only"
preserve_transactions=true
target_fencing=true
[jobs.source_options]
slot_name="orders_slot"
publication_name="orders_pub"
[[jobs.mappings]]
source_namespace="public"
source_name="orders"
target_namespace="public"
target_name="sales"
key_columns=["id"]
""")

    def cli(*args, fail=False):
        result = subprocess.run([binary, "metadata", *args], env=env, capture_output=True, timeout=45)
        for value in [password, credential]:
            assert value.encode() not in result.stdout + result.stderr
        if fail:
            assert result.returncode != 0
        elif result.returncode:
            sys.exit(result.stderr.decode(errors="replace"))
        return result.stdout

    cli("init")
    cli("workspace-import", "--path", ws, "--secrets", local)
    assert not local.exists() and not calls
    raw = sql("SELECT workspace FROM defnex.workspace_versions")
    assert "external:SRC_PASS" in raw and credential not in raw and password not in raw
    check = ("reconcile", "--job", "orders", "--secrets", local, "--content")
    assert json.loads(cli(*check))["matched"]
    assert calls == expected_calls
    password, credential = secrets.token_hex(24), secrets.token_hex(24)
    sql(f"ALTER ROLE {role} PASSWORD '{password}'")
    tok.write_text(credential)
    if live:
        live.revoke(source_token)
        cli(*check, fail=True)
        source_token = live.issue()
        live.publish(role, password)
        vault_file.write_text(source_token)
    assert json.loads(cli(*check))["matched"]
    assert calls == expected_calls * 2
    deny = True
    cli(*check, fail=True)
    assert not local.exists()
    # Keep a single managed worker alive throughout failed and successful rotations.
    deny = False
    env["DEFNEX_PG_PASSWORD_REFRESH_SECONDS"] = "1"
    with socket.socket() as address:
        address.bind(("127.0.0.1", 0))
        metrics_addr = f"127.0.0.1:{address.getsockname()[1]}"
    worker = subprocess.Popen([str(Path(binary).absolute()), "run", "--job", "orders",
                               "--metrics-bind", metrics_addr, "--max-batches", "5"],
                              env=env, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    protected = [password, credential] + ([source_token] if live else [])

    def wait_for(predicate, label):
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline and worker.poll() is None:
            if predicate():
                return
            time.sleep(0.15)
        raise AssertionError(label)

    def connections():
        return sql(f"""SELECT s.active_pid, a.pid FROM pg_replication_slots s, pg_stat_activity a
                       WHERE s.slot_name='orders_slot' AND s.active AND a.usename='{role}'
                       AND a.datname=current_database() AND a.backend_type='client backend'""").strip()

    def checkpoint(n):
        return sql("SELECT batch_seq FROM defnex.checkpoints WHERE pipeline_id='orders'").strip() == str(n)

    def scrape():
        with urlopen(f"http://{metrics_addr}/metrics", timeout=3) as response:
            return response.read().decode()

    def samples():
        return {line.split("{", 1)[0]: float(line.split()[-1]) for line in scrape().splitlines()
                if line.startswith("defnex_") and 'pipeline_id="orders"' in line}

    def refreshed(outcome, count):
        metrics = scrape()
        for side in ["source", "target"]:
            label = f'side="{side}",result="{outcome}"'
            if not any(line.startswith("defnex_pg_password_refresh_total{") and label in line
                       and int(line.split()[-1]) >= count for line in metrics.splitlines()):
                return False
        return True

    try:
        wait_for(connections, "waiting for both PostgreSQL connections")
        pids = connections().split("|")
        assert len(pids) == 2
        sql("INSERT INTO orders VALUES (2, 'before')")
        wait_for(lambda: checkpoint(1), "first transaction")
        wait_for(lambda: samples().get("defnex_events_applied_total") == 1, "worker metrics")
        first = samples()
        assert first["defnex_applied_bytes_total"] > 0 and first["defnex_queue_capacity"] == 1
        assert first["defnex_replication_lag_seconds"] >= 0 and first["defnex_checkpoint_age_seconds"] >= 0
        assert first["defnex_last_write_timestamp_seconds"] > 0 and first["defnex_retries_total"] == 0
        deny = True  # Deny the independent AWS agent fixture as well.
        if live:
            live.revoke(source_token)
        wait_for(lambda: refreshed("failure", 1), "provider denial")
        sql("INSERT INTO orders VALUES (3, 'denied')")
        wait_for(lambda: checkpoint(2), "provider outage interrupted replication")
        password = secrets.token_hex(24)
        protected.append(password)
        deny = False
        if live:
            live.publish(role, password)
            source_token = live.issue()
            protected.append(source_token)
            vault_file.write_text(source_token)
        wait_for(lambda: refreshed("failure", 3), "invalid password")
        assert connections().split("|") == pids
        sql("INSERT INTO orders VALUES (4, 'invalid password')")
        wait_for(lambda: checkpoint(3), "invalid password interrupted replication")
        # The first new client must wait for the transaction in flight.
        sql("INSERT INTO orders VALUES (5, 'in flight'), (6, 'same transaction')")
        wait_for(lambda: sql(f"SELECT 1 FROM pg_stat_activity WHERE pid={pids[1]} AND wait_event='PgSleep'").strip(),
                 "writer never entered the guarded transaction")
        password = secrets.token_hex(24) + r" '\ host=invalid"
        protected.append(password)
        sql(f"ALTER ROLE {role} PASSWORD $pw$" + password + "$pw$")
        if live:
            live.publish(role, password)
        wait_for(lambda: refreshed("success", 1), "source and target handover")
        next_pids = connections().split("|")
        assert len(next_pids) == 2 and not set(pids).intersection(next_pids)
        assert checkpoint(4)
        current = samples()
        assert current["defnex_replication_lag_seconds"] >= 3.8
        assert current["defnex_last_write_timestamp_seconds"] > first["defnex_last_write_timestamp_seconds"]
        assert current["defnex_applied_bytes_total"] > first["defnex_applied_bytes_total"]
        sql("INSERT INTO orders SELECT n, 'after' FROM generate_series(7,106) AS n")
        worker.wait(timeout=20)
    finally:
        if worker.poll() is None:
            worker.kill()
        output, errors = worker.communicate(timeout=10)
        for value in protected:
            assert value.encode() not in output + errors
        if worker.returncode:
            print(errors.decode(errors="replace"), file=sys.stderr)
    assert worker.returncode == 0 and checkpoint(5)
    assert sql("SELECT count(*),count(DISTINCT id) FROM applications").strip() == "105|105"
    assert sql("SELECT DISTINCT writer FROM applications WHERE id<=6").strip() == pids[1]
    assert sql("SELECT DISTINCT writer FROM applications WHERE id>=7").strip() == next_pids[1]
    assert sql("""SELECT count(*) FROM defnex.pipeline_runs r JOIN defnex_control.worker_epochs w
                  ON w.pipeline_id=r.pipeline_id AND w.epoch=r.run_id WHERE r.pipeline_id='orders'
                  AND r.state='stopped' AND r.batches_committed=5 AND r.events_applied=105""").strip() == "1"
    assert sql("SELECT count(*) FROM defnex.pipeline_runs").strip() == "1"
    assert json.loads(cli(*check))["matched"]
    if live:
        print("Real Vault KV v2, HTTPS, scoped read, denial, revocation and live rotation passed")
    for server in [vault, aws]:
        server.shutdown()
        server.server_close()
print("Vault HTTPS and AWS agent fixtures, active PostgreSQL rotation, denial, fencing and checkpoints passed")
