"""Exercise mandatory access, policy checks and two-person decisions on a disposable database."""
from contextlib import ExitStack
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import time

if not __debug__ or os.getenv("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 3:
    sys.exit("Requires a disposable metadata test fixture and a built binary")
container, binary = sys.argv[1:]
assert re.fullmatch(r"[0-9a-f]{64}", container)
binary = str(Path(binary).resolve(strict=True))
port = subprocess.check_output(["docker", "port", container, "5432/tcp"], text=True).strip()
assert re.fullmatch(r"127\.0\.0\.1:[0-9]+", port)
db = "access_" + secrets.token_hex(8)
fixture = Path(__file__).resolve().parents[1] / "crates/replicator-cli/tests/fixtures"
subprocess.check_call(["docker", "exec", container, "createdb", "-U", "postgres", "-O", "defnex", db])


def sql(query):
    return subprocess.check_output(
        ["docker", "exec", "-i", container, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
         "-U", "defnex", "-d", db], input=query, text=True, timeout=15
    ).strip()


def shutdown(proc):
    if proc.poll() is None:
        proc.terminate()
    proc.wait(timeout=15)


def console(stack, user, role="admin"):
    directory = Path(stack.enter_context(tempfile.TemporaryDirectory()))
    (directory / "workspace.toml").write_bytes((fixture / "workspace-c60018a.toml").read_bytes())
    env = {k: v for k, v in os.environ.items() if not k.startswith("DEFNEX_")}
    password = secrets.token_hex(24)
    env.update(DEFNEX_METADATA_HOST="127.0.0.1", DEFNEX_METADATA_PORT=port.split(":")[1],
               DEFNEX_METADATA_DATABASE=db, DEFNEX_METADATA_PASSWORD=os.environ["DEFNEX_METADATA_PASSWORD"],
               DEFNEX_METADATA_TLS="false", DEFNEX_UI_USER=user, DEFNEX_UI_PASSWORD=password,
               DEFNEX_DB_A_PASSWORD="fixture", DEFNEX_DB_B_PASSWORD="fixture",
               DEFNEX_UI_ROLES=json.dumps({"local:" + user: role} if role else {"local:other": "admin"}))
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        listen = probe.getsockname()[1]
    proc = subprocess.Popen([binary, "ui", "--bind", f"127.0.0.1:{listen}", "--config", "workspace.toml"],
                            cwd=directory, env=env)
    stack.callback(shutdown, proc)
    cookie = ""

    def api(path, method="GET", body=None, status=200, version=None, approval=None):
        nonlocal cookie
        headers = {"Content-Type": "application/json", "Cookie": cookie}
        if version is not None:
            headers["If-Match"] = f'"{version}"'
        if approval is not None:
            headers["X-DefneX-Approval"] = approval
        conn = http.client.HTTPConnection("127.0.0.1", listen, timeout=12)
        try:
            conn.request(method, path, json.dumps(body) if body is not None else None, headers)
            res = conn.getresponse()
            raw = res.read()
            assert res.status == status, (path, status, res.status)
            if res.getheader("Set-Cookie"):
                cookie = res.getheader("Set-Cookie").split(";")[0]
            if path != "/healthz":
                assert "no-store" in res.getheader("Cache-Control", "")
            return json.loads(raw) if raw and "application/json" in res.getheader("Content-Type", "") else raw
        finally:
            conn.close()

    for _ in range(120):
        assert proc.poll() is None, "console exited"
        try:
            api("/healthz")
            break
        except ConnectionRefusedError:
            time.sleep(0.1)
    api("/", status=303)
    assert b'id="app"' not in api("/login")
    for path in ["/metrics", "/api/workspace", "/api/auth/session", "/api/status", "/api/logs"]:
        api(path, status=401)
    api("/api/auth/login", "POST", {"username": user, "password": password}, 200 if role else 403)
    if role:
        assert b'id="app"' in api("/")
    else:
        api("/", status=303)
    return api


with ExitStack() as stack:
    first = console(stack, "proposer")
    second = console(stack, "reviewer")
    viewer = console(stack, "reader", "viewer")
    console(stack, "unassigned", None)
    ws = first("/api/workspace")["workspace"]
    sql("UPDATE defnex.governance_policy SET dual_approval=true, required_masks=ARRAY['email']")
    first("/api/workspace", "PUT", ws, 400, 1)
    ws["jobs"][0]["mappings"][0]["masking_rules"] = [{"column": "email", "strategy": "redact"}]
    assert first("/api/workspace", "PUT", ws, 200, 1)["version"] == 2
    restore = "/api/workspace/rollback"
    first(restore, "POST", {"version": 1}, 400, 2)
    sql("UPDATE defnex.governance_policy SET required_masks='{}'")
    request = first(restore, "POST", {"version": 1}, 202, 2)["pending_approval"]
    assert not request["can_approve"]
    first(restore, "POST", {"version": 1}, 409, 2, request["id"])
    viewer(restore, "POST", {"version": 1}, 403, 2, request["id"])
    second(restore, "POST", {"version": 2}, 409, 2, request["id"])
    review = second(restore, "POST", {"version": 1}, 202, 2)["pending_approval"]
    assert review["id"] == request["id"] and review["can_approve"]
    assert second(restore, "POST", {"version": 1}, 200, 2, review["id"])["version"] == 3
    second(restore, "POST", {"version": 1}, 409, 3, review["id"])
    cursor = (fixture / "orders-v1.json").read_text().strip()
    sql("INSERT INTO defnex.pipelines(pipeline_id) VALUES ('orders') ON CONFLICT DO NOTHING")
    sql(f"INSERT INTO defnex.checkpoints(pipeline_id,batch_seq,payload) VALUES ('orders',17,$cp${cursor}$cp$)")
    reset = "/api/jobs/orders/checkpoint/reset"
    pending = first(reset, "POST", status=202)["pending_approval"]["id"]
    first(reset, "POST", status=409, approval=pending)
    sql("UPDATE defnex.pending_approvals SET expires_at=clock_timestamp()-interval '1 second'")
    second(reset, "POST", status=409, approval=pending)
    assert sql("SELECT batch_seq FROM defnex.checkpoints") == "17"
    next_id = first(reset, "POST", status=202)["pending_approval"]["id"]
    assert next_id != pending
    assert second(reset, "POST", approval=next_id)["reset"]
    second(reset, "POST", status=409, approval=next_id)
    assert sql("SELECT count(*) FROM defnex.checkpoints") == "0"
    first("/api/auth/logout", "POST")
    first("/", status=303)
    first("/api/status", status=401)
    print("Console access, central masking, rollback and checkpoint reviews passed")
