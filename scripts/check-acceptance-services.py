"""Run selected, opt-in acceptance tests on a fresh management PostgreSQL instance."""
import argparse
import os
from pathlib import Path
import re
import secrets
import subprocess as sp
import sys
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("binary", type=Path)
parser.add_argument("checks", nargs="+", choices=["vault", "siem", "kafka"])
args = parser.parse_args()
if os.getenv("DEFNEX_TEST_METADATA") != "1" or not __debug__:
    parser.error("Set DEFNEX_TEST_METADATA=1 and enable assertions")
binary = str(args.binary.resolve(strict=True))
root = Path(__file__).resolve().parents[1]
env = {k: v for k, v in os.environ.items() if not k.startswith(("DEFNEX_", "PG"))}
if os.getenv("DEFNEX_TEST_OPENSSL"):
    env["DEFNEX_TEST_OPENSSL"] = os.environ["DEFNEX_TEST_OPENSSL"]
env.update(POSTGRES_PASSWORD=secrets.token_hex(24), DEFNEX_METADATA_PASSWORD=secrets.token_hex(24),
           DEFNEX_TEST_METADATA="1", DEFNEX_METADATA_HOST="127.0.0.1", DEFNEX_METADATA_TLS="false",
           DEFNEX_TEST_VAULT="1", DEFNEX_TEST_KAFKA_ACL="1")


def docker(*args):
    return sp.check_output(["docker", *args], env=env, text=True, timeout=90).strip()


bootstrap = root / "charts/defnex/files/bootstrap.sql"
cid = docker("run", "-d", "--pull=never", "-p", "127.0.0.1::5432", "-e", "POSTGRES_DB=defnex",
             "-e", "POSTGRES_PASSWORD", "-e", "DEFNEX_METADATA_PASSWORD", "-v",
             f"{bootstrap}:/docker-entrypoint-initdb.d/01.sql:ro", "postgres:16-alpine", "-c", "wal_level=logical")
assert re.fullmatch("[0-9a-f]{64}", cid)
try:
    endpoint = docker("port", cid, "5432/tcp")
    assert re.fullmatch(r"127\.0\.0\.1:\d+", endpoint)
    env["DEFNEX_METADATA_PORT"] = endpoint.split(":")[1]
    for _ in range(45):
        if sp.call(["docker", "exec", cid, "pg_isready", "-h", "127.0.0.1", "-U", "postgres", "-q"]) == 0:
            break
        time.sleep(1)
    else:
        sys.exit("Temporary PostgreSQL unavailable")
    for name in dict.fromkeys(args.checks):
        check = {"kafka": "kafka-tls", "vault": "secret-providers", "siem": "siem"}[name]
        sp.run([sys.executable, "-B", "-u", f"scripts/check-{check}.py", cid, binary],
               cwd=root, env=env, check=True)
finally:
    docker("rm", "-fv", cid)
