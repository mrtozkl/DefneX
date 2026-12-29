"""Exercise the audit queue with a private PostgreSQL database and a loopback HTTPS receiver."""
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import ssl
from contextlib import closing
import subprocess
import sys
import tempfile
import threading
import time

if os.getenv("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 3 or not __debug__:
    sys.exit("Requires a disposable PostgreSQL fixture and assertions")
container, binary = sys.argv[1:]
assert re.fullmatch("[0-9a-f]{64}", container)
endpoint = subprocess.check_output(["docker", "port", container, "5432/tcp"], text=True).strip()
assert re.fullmatch(r"127\.0\.0\.1:\d+", endpoint)
db = "audit_" + secrets.token_hex(8)
subprocess.check_call(["docker", "exec", container, "createdb", "-U", "postgres", "-O", "defnex", db])
key = secrets.token_bytes(32)
token = secrets.token_hex(24)
private = secrets.token_hex(20)
received = []
reply = 503
waiting = threading.Event()
release = threading.Event()


def sql(stmt, fail=False):
    result = subprocess.run(["docker", "exec", "-i", container, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                             "-U", "defnex", "-d", db], input=stmt.encode(), capture_output=True, timeout=30)
    assert (result.returncode != 0) == fail, result.stderr
    return result.stdout.decode().strip()


class Receiver(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        assert self.path == "/events"
        assert self.headers["Authorization"] == "Bearer " + token
        expected = "sha256=" + hmac.digest(key, body, "sha256").hex()
        if not hmac.compare_digest(self.headers.get("X-Defnex-Signature", ""), expected):
            self.send_error(401)
            return
        envelope = json.loads(body)
        assert envelope["type"] == "defnex.siem.v1"
        assert self.headers["Idempotency-Key"] == f'{envelope["stream_id"]}:{envelope["sequence"]}'
        assert all(s.encode() not in body for s in (key.hex(), token, private, env["DEFNEX_METADATA_PASSWORD"]))
        received.append((envelope, body))
        status = reply
        if status == 204:
            ident = envelope["stream_id"], envelope["sequence"]
            with closing(sqlite3.connect(ledger)) as sink, sink:
                sink.execute("INSERT OR IGNORE INTO records VALUES (?,?,?)", (*ident, body))
                if sink.execute("SELECT body FROM records WHERE stream=? AND seq=?",
                                ident).fetchone()[0] != body:
                    status = 409
        if status == 429:
            waiting.set()
            assert release.wait(timeout=15)
        self.send_response(status)
        if status == 307:
            self.send_header("Location", "/redirect")
        self.end_headers()


def cli(*args, fail=False, override=None):
    result = subprocess.run([binary, "metadata", *args], env={**env, **(override or {})},
                            capture_output=True, timeout=45)
    assert all(s.encode() not in result.stdout + result.stderr for s in (key.hex(), token, env["DEFNEX_METADATA_PASSWORD"]))
    if fail:
        assert result.returncode != 0
    elif result.returncode:
        sys.exit(result.stderr.decode(errors="replace"))
    elif args != ("init",):
        return json.loads(result.stdout)


def siem(*args, **options):
    return cli("siem", *args, **options)


with tempfile.TemporaryDirectory() as temp:
    root = Path(temp).absolute()
    ledger = root / "receiver.sqlite"
    with closing(sqlite3.connect(ledger)) as sink, sink:
        sink.execute("CREATE TABLE records(stream text, seq integer, body blob, PRIMARY KEY(stream,seq))")
    cert, tls_key = root / "cert.pem", root / "key.pem"
    subprocess.run([os.getenv("DEFNEX_TEST_OPENSSL", "openssl"), "req", "-x509", "-newkey", "rsa:2048",
                    "-nodes", "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", tls_key, "-out", cert], check=True, capture_output=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Receiver)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, tls_key)
    server.socket = tls.wrap_socket(server.socket, server_side=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    secret, auth = root / "signing", root / "token"
    secret.write_text(key.hex() + "\n")
    auth.write_text(token + "\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith("DEFNEX_")}
    env.update(DEFNEX_METADATA_HOST="127.0.0.1", DEFNEX_METADATA_PORT=endpoint.split(":")[1],
               DEFNEX_METADATA_PASSWORD=os.environ["DEFNEX_METADATA_PASSWORD"], DEFNEX_METADATA_TLS="false",
               DEFNEX_METADATA_DATABASE=db, DEFNEX_SIEM_URL=f"https://127.0.0.1:{server.server_port}/events",
               DEFNEX_SIEM_TOKEN_FILE=str(auth), DEFNEX_SIEM_HMAC_KEY_FILE=str(secret), DEFNEX_SIEM_CA_FILE=str(cert))
    cli("init")
    assert not siem("status")["enabled"]
    siem("enable", override={"DEFNEX_SIEM_URL": "http://127.0.0.1/events"}, fail=True)
    assert siem("enable")["pending"] == 1
    cli("workers")
    cli("workspace-import", "--path", root / private, fail=True)
    insert = """INSERT INTO defnex.audit_events(payload) VALUES ('{"type":"defnex.audit","action":"demo"}');"""
    before = siem("status")
    sql("BEGIN; " + insert + " ROLLBACK")
    assert siem("status") == before
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(sql, [insert] * 8))
    sql("""INSERT INTO defnex.pipelines(pipeline_id) VALUES ('orders');
           INSERT INTO defnex.pipeline_runs(pipeline_id,source_engine,target_engine,state)
               VALUES ('orders','postgres','postgres','starting');
           UPDATE defnex.pipeline_runs SET state='running';
           UPDATE defnex.pipeline_runs SET heartbeat_at=now();
           UPDATE defnex.pipeline_runs SET state='stopped',finished_at=now()""")
    assert siem("verify")["verified"]
    before = siem("status")
    assert before["pending"] == 14, before
    sql("""INSERT INTO defnex.audit_events_archive
           SELECT a.*,now() FROM defnex.audit_events a WHERE event_id=1""")
    for stmt in ["UPDATE defnex.audit_events SET payload=payload", "DELETE FROM defnex.audit_events",
                 "DELETE FROM defnex.audit_events_archive", "UPDATE defnex.audit_events_archive SET payload=payload",
                 "TRUNCATE defnex.audit_events", "UPDATE defnex.siem_outbox SET seq=seq",
                 "UPDATE defnex.siem_state SET delivered=issued,anchor=head",
                 "UPDATE defnex.siem_state SET head=anchor", "UPDATE defnex.siem_state SET destination=NULL",
                 "TRUNCATE defnex.audit_events_archive", "TRUNCATE defnex.siem_outbox", "DELETE FROM defnex.siem_outbox"]:
        sql(stmt, fail=True)
    for op in ["send", "enable"]:
        siem(op, override={"DEFNEX_SIEM_URL": env["DEFNEX_SIEM_URL"] + "/different"}, fail=True)
    assert not received
    siem("send", fail=True)
    reply = 307
    siem("send", fail=True)
    assert len(received) == 2 and received[0] == received[1]
    assert siem("status") == before
    reply = 204
    assert siem("send", "--limit", "2")["sent"] == 2
    assert received[0] == received[2]
    paused = siem("pause")
    assert paused["paused"] and siem("send")["sent"] == 0
    sql(insert)
    assert siem("status")["pending"] == paused["pending"] + 1
    siem("enable")
    assert siem("verify")["verified"]
    siem("send")
    completed = siem("status")
    assert completed["pending"] == 0 and siem("verify")["verified"]
    assert completed["delivered"] == completed["issued"] == len(received)-2
    assert sql("SELECT count(*) FROM defnex.siem_outbox") == "0"
    previous = bytes(32)
    actions = []
    for seq, (event, raw) in enumerate(received[2:], start=1):
        assert event["stream_id"] == completed["stream_id"] and seq == event["sequence"]
        assert previous.hex() == event["previous_sha256"]
        payload = raw.split(b',"event":', 1)[1][:-1]
        previous = hashlib.sha256(previous + seq.to_bytes(8, "big") + payload).digest()
        assert event["sha256"] == previous.hex()
        actions.append(event["event"]["action"])
    assert previous.hex() == completed["delivered_sha256"]
    assert actions.count("demo") == 9
    assert actions.count("worker.running") == 1
    assert {"cli.metadata.workers", "cli.metadata.workspace-import", "worker.starting", "worker.stopped"} <= set(actions)
    # The long-lived sender owns a session lock while waiting for the receiver.
    # Hold the first response so a second process can try to take the queue.
    sql(insert)
    reply = 429
    offset = len(received)
    agent = subprocess.Popen([binary, "metadata", "siem", "serve"], env=env,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        assert waiting.wait(timeout=15)
        siem("send", fail=True)
        assert len(received) == offset + 1
        reply = 204
        release.set()
        deadline = time.monotonic() + 20
        while siem("status")["pending"]:
            assert time.monotonic() < deadline and agent.poll() is None
            time.sleep(0.25)
        assert len(received) == offset + 2 and received[-1] == received[-2]
    finally:
        release.set()
        agent.terminate()
        logs = b"".join(agent.communicate(timeout=15))
        assert b"HTTP 429" in logs and token.encode() not in logs and key.hex().encode() not in logs
    # Restore a queue captured just before delivery. The HTTPS receiver has
    # its own durable ledger that is never rolled back with the source.
    sql(insert)
    dump = subprocess.check_output(["docker", "exec", container, "pg_dump", "-U", "postgres",
                                    "-d", db, "-Fc"], timeout=60)
    fake = root / "wrong-key"
    fake.write_text(secrets.token_hex(32) + "\n")
    siem("send", override={"DEFNEX_SIEM_HMAC_KEY_FILE": str(fake)}, fail=True)
    assert siem("status")["pending"] == 1
    assert siem("send")["sent"] == 1
    original = siem("status")
    assert original["pending"] == 0
    archived = received[-1]
    restored = db + "_restore"
    subprocess.run(["docker", "exec", container, "createdb", "-U", "postgres", "-O", "defnex",
                    restored], check=True, timeout=30)
    subprocess.run(["docker", "exec", "-i", container, "pg_restore", "--exit-on-error", "-U", "postgres",
                    "-d", restored], input=dump, check=True, timeout=60)
    isolated = {"DEFNEX_METADATA_DATABASE": restored}
    assert siem("status", override=isolated)["pending"] == 1
    offset = len(received)
    assert siem("send", override=isolated)["sent"] == 1
    assert len(received) == offset + 1 and received[-1] == archived
    final = siem("status", override=isolated)
    assert final["pending"] == 0 and siem("verify", override=isolated)["verified"]
    assert final["delivered_sha256"] == original["delivered_sha256"]
    with closing(sqlite3.connect(ledger)) as sink:
        copies = sink.execute("SELECT seq,body FROM records WHERE stream=? ORDER BY seq",
                              (final["stream_id"],)).fetchall()
        assert [seq for seq, _ in copies] == list(range(1, final["delivered"] + 1))
        assert copies[-1][1] == archived[1]
    print("SIEM restore, independent receipt ledger and identical redelivery passed", len(copies))
    # Simulate storage damage with fixture owner privileges. No corrupt event may leave.
    sql(insert + """ALTER TABLE defnex.siem_outbox DISABLE TRIGGER protect_siem_rows;
        UPDATE defnex.siem_outbox SET payload=replace(payload,'demo','changed');
        ALTER TABLE defnex.siem_outbox ENABLE TRIGGER protect_siem_rows;""")
    total = len(received)
    siem("verify", fail=True)
    siem("send", fail=True)
    assert siem("status")["pending"] == 1 and len(received) == total
    server.shutdown()
    server.server_close()
print("SIEM audit protection, concurrency, HTTPS signing, redaction, retry, pause and tamper detection passed")
