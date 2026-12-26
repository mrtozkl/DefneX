"""Exercise the real metadata client with a disposable PostgreSQL and an ephemeral private CA."""
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time


if not __debug__ or os.getenv("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 2:
    sys.exit("Use DEFNEX_TEST_METADATA=1 python3 -B scripts/check-metadata-tls.py PATH_TO_DEFNEX")

binary = Path(sys.argv[1]).resolve(strict=True)
root = Path(__file__).resolve().parents[1]
bootstrap = root / "charts/defnex/files/bootstrap.sql"
openssl = os.getenv("DEFNEX_TEST_OPENSSL", "openssl")
password = secrets.token_hex(32)
env = {k: v for k, v in os.environ.items() if not k.startswith(("DEFNEX_", "PG", "POSTGRES_"))}
env.update(DEFNEX_METADATA_PASSWORD=password, DEFNEX_METADATA_HOST="127.0.0.1")


def docker(*args, data=None, extra=None):
    result = subprocess.run(["docker", *args], input=data, capture_output=True, check=True,
                            env={**env, **(extra or {})}, timeout=120)
    return result.stdout.decode().strip()


def issue_certs(directory):
    def generate(*args):
        subprocess.run([openssl, *args], cwd=directory, stderr=subprocess.PIPE, check=True, timeout=30)

    for name in ("root", "unrelated"):
        generate("req", "-newkey", "rsa:2048", "-nodes", "-x509", "-days", "2",
                 "-sha256", "-subj", "/CN=DefneX Test " + name, "-addext", "basicConstraints=critical,CA:TRUE",
                 "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-keyout", name + ".key", "-out", name + ".pem")
    generate("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=DefneX Test DB",
             "-keyout", "server.key", "-out", "server.csr")
    for name, san, days in (("expired", "IP:127.0.0.1", "-1"), ("wrong", "DNS:other.invalid", "1"),
                            ("valid", "IP:127.0.0.1", "1")):
        (directory / "extensions").write_text(
            "basicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\nsubjectAltName=" + san + "\n")
        generate("x509", "-req", "-in", "server.csr", "-CA", "root.pem", "-CAkey", "root.key",
                 "-CAcreateserial", "-sha256", "-days", days, "-extfile", "extensions", "-out", name + ".crt")
    (directory / "malformed.pem").write_text("invalid")


def check(label, ca="root.pem", *, valid=False, tls=None):
    config = env.copy()
    if ca:
        config["DEFNEX_METADATA_CA_FILE"] = str(tmp / ca)
    if tls is not None:
        config["DEFNEX_METADATA_TLS"] = tls
    result = subprocess.run([binary, "metadata", "init"], env=config, cwd=tmp, capture_output=True, timeout=30)
    output = result.stdout + result.stderr
    assert password.encode() not in output, "credential appeared in client output"
    if valid:
        assert result.returncode == 0 and b"metadata schema" in output, label
    else:
        assert result.returncode != 0 and b"metadata PostgreSQL connection failed" in output, label


def present(cert):
    # Reload in the private test instance. Wait until that exact leaf is served
    # to avoid attributing a failure to a stale certificate or a reload race.
    leaf = (tmp / (cert + ".crt")).read_bytes()
    docker("exec", "-i", "--user", "postgres", container, "sh", "-ec",
           'umask 077; cat > "$PGDATA/server.crt"', data=leaf)
    docker("exec", container, "psql", "-X", "-U", "postgres", "-v", "ON_ERROR_STOP=1",
           "-c", "ALTER SYSTEM SET ssl = on", "-c", "SELECT pg_reload_conf()")
    expected = b"".join(leaf.split())
    for _ in range(25):
        probe = subprocess.run([openssl, "s_client", "-starttls", "postgres", "-connect", address, "-showcerts"],
                               input=b"", capture_output=True, timeout=8)
        if expected in b"".join(probe.stdout.split()):
            return
        time.sleep(0.2)
    raise AssertionError("PostgreSQL did not present the " + cert + " certificate")


with tempfile.TemporaryDirectory() as scratch:
    tmp = Path(scratch).resolve()
    issue_certs(tmp)
    container = docker("run", "-d", "--rm", "--tmpfs", "/var/lib/postgresql/data",
                       "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=defnex",
                       "-e", "DEFNEX_METADATA_PASSWORD", "--mount",
                       f"type=bind,source={bootstrap},target=/docker-entrypoint-initdb.d/01-defnex.sql,readonly",
                       "postgres:16-alpine", extra={"POSTGRES_PASSWORD": secrets.token_hex(32)})
    assert re.fullmatch("[0-9a-f]{64}", container)
    try:
        address = docker("port", container, "5432/tcp")
        assert re.fullmatch(r"127\.0\.0\.1:\d+", address)
        env["DEFNEX_METADATA_PORT"] = address.split(":")[1]
        docker("exec", container, "sh", "-ec",
               "until pg_isready -q -h 127.0.0.1 -U defnex -d defnex; do sleep 1; done")
        check("default TLS must reject a plaintext server")
        docker("exec", "-i", "--user", "postgres", container, "sh", "-ec",
               'umask 077; cat > "$PGDATA/server.key"', data=(tmp / "server.key").read_bytes())
        present("valid")
        check("matching SAN and trusted private CA", valid=True)
        check("no private trust root", None)
        check("unrelated CA", "unrelated.pem")
        check("invalid PEM", "malformed.pem")
        present("wrong")
        check("wrong subject alternative name")
        present("expired")
        check("expired certificate")
        present("valid")
        check("recovery after certificate replacement", valid=True, tls="true")
        print("Metadata TLS passed: private CA, plaintext refusal, trust, SAN, expiry and recovery")
    finally:
        docker("stop", "-t", "5", container)
