"""Real Kafka 3.9 mTLS and SASL/PLAIN with rotating short-lived fixture certificates."""

import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess as sp
import sys
import tempfile
import time

if not __debug__ or os.getenv("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 3:
    sys.exit("Requires the disposable clean-install database")
pg, binary = sys.argv[1:]
assert re.fullmatch("[0-9a-f]{64}", pg)
openssl = os.getenv("DEFNEX_TEST_OPENSSL") or shutil.which("openssl")
if not openssl and os.name == "nt":
    openssl = Path(os.environ["ProgramFiles"]) / "Git/usr/bin/openssl.exe"
if not openssl or not shutil.which(openssl):
    sys.exit("Kafka TLS tests need OpenSSL. Set DEFNEX_TEST_OPENSSL to the executable.")
password = secrets.token_hex(24)


def docker(*args, data=None):
    return sp.check_output(
        ["docker", *args], input=data, text=True, encoding="utf-8", errors="replace", timeout=90
    ).strip()


def sql(stmt):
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
        "postgres",
        data=stmt,
    )


def certificates(path):
    def create(*args):
        sp.run([openssl, *args], cwd=path, check=True, capture_output=True, timeout=30)

    create(
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=fixture-ca",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-keyout",
        "ca.key",
        "-out",
        "ca.crt",
    )
    for name in ["server", "first", "second"]:
        create(
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=" + name,
            "-keyout",
            name + ".key",
            "-out",
            name + ".csr",
        )
        role = "serverAuth\nsubjectAltName=IP:127.0.0.1" if name == "server" else "clientAuth"
        (path / "extensions").write_text("basicConstraints=CA:FALSE\nextendedKeyUsage=" + role + "\n")
        create(
            "x509",
            "-req",
            "-in",
            name + ".csr",
            "-CA",
            "ca.crt",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-days",
            "1",
            "-extfile",
            "extensions",
            "-out",
            name + ".crt",
        )
    (path / "server.pem").write_bytes(
        (path / "server.key").read_bytes() + (path / "server.crt").read_bytes()
    )


def exercise(tmp):
    certificates(tmp)
    endpoint = docker("port", pg, "5432/tcp")
    assert re.fullmatch(r"127\.0\.0\.1:[0-9]+", endpoint)
    with socket.socket() as port:
        port.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{port.getsockname()[1]}"
    props = f"""node.id=1
process.roles=broker,controller
listeners=AUTH://:9092,CONTROLLER://localhost:9093,INTERNAL://localhost:9094
advertised.listeners=AUTH://{address},INTERNAL://localhost:9094
listener.security.protocol.map=AUTH:SASL_SSL,CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
controller.quorum.voters=1@localhost:9093
log.dirs=/tmp/fixture-kraft
offsets.topic.replication.factor=1
ssl.keystore.type=PEM
ssl.keystore.location=/tmp/server.pem
ssl.truststore.type=PEM
ssl.truststore.location=/tmp/ca.crt
listener.name.auth.ssl.client.auth=required
sasl.enabled.mechanisms=PLAIN
listener.name.auth.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required user_worker="{password}";
"""
    (tmp / "fixture.properties").write_text(props)
    container = docker(
        "create",
        "-p",
        address + ":9092",
        "--entrypoint",
        "/bin/bash",
        "apache/kafka:3.9.1",
        "-ec",
        "cd /opt/kafka/bin && ./kafka-storage.sh format -t $(./kafka-storage.sh random-uuid) -c /tmp/fixture.properties && exec ./kafka-server-start.sh /tmp/fixture.properties",
    )
    try:
        for filename in ["server.pem", "ca.crt", "fixture.properties"]:
            docker("cp", str(tmp / filename), container + ":/tmp/" + filename)
        docker("start", container)
        for _ in range(90):
            logs = docker("logs", container)
            if "Kafka Server started" in logs:
                break
            if docker("inspect", "-f", "{{.State.Running}}", container) != "true":
                raise RuntimeError(logs[-800:].replace(password, "***"))
            time.sleep(1)
        else:
            raise TimeoutError("Kafka broker did not start")
        tools = [
            "exec",
            container,
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "localhost:9094",
        ]
        docker(*tools, "--create", "--topic", "secure", "--replication-factor", "1", "--partitions", "1")
        sql(
            """CREATE TABLE secure_in(id int PRIMARY KEY);
CREATE PUBLICATION secure_pub FOR TABLE secure_in;
SELECT pg_create_logical_replication_slot('secure_slot','pgoutput');
INSERT INTO secure_in VALUES(1);"""
        )

        def deliver(name, secret, expected):
            identity = f'client_cert_path="{name}.crt"\nclient_key_path="{name}.key"' if name else ""
            (tmp / "secure.toml").write_text(
                f"""pipeline_id="secure_sink"
[engine]
batch_size=1
max_retries=0
[checkpoint]
path="secure.json"
[source]
engine="postgres"
host="127.0.0.1"
port={endpoint.split(':')[1]}
database="postgres"
username="postgres"
password="${{POSTGRES_PASSWORD}}"
publication_name="secure_pub"
slot_name="secure_slot"
[target]
engine="kafka"
brokers=["{address}"]
topic="secure"
sasl_username="worker"
sasl_password="${{BROKER_PASSWORD}}"
[target.tls]
enabled=true
ca_cert_path="ca.crt"
{identity}
[[mappings]]
source_namespace="public"
source_name="secure_in"
target_name="secure"
key_columns=["id"]
"""
            )
            print("Kafka mTLS", name or "(no certificate)", "expect success", expected, flush=True)
            try:
                result = sp.run(
                    [binary, "run", "--config", "secure.toml", "--once"],
                    env=dict(os.environ, BROKER_PASSWORD=secret),
                    cwd=tmp,
                    capture_output=True,
                    timeout=35,
                )
            except sp.TimeoutExpired:
                print(
                    docker("logs", "--tail", "10", container).replace(password, "***")[-900:], flush=True
                )
                raise
            assert secret.encode() not in result.stderr + result.stdout
            if (result.returncode == 0) != expected:
                raise AssertionError(result.stderr.decode(errors="replace")[-550:])
            if not expected:
                assert b"Kafka connect" in result.stderr + result.stdout
                reason = "Invalid username or password" if name else "SSL handshake failed"
                assert reason in docker("logs", container), f"Expected broker to reject login ({reason})"

        deliver("first", password, True)
        sql("INSERT INTO secure_in VALUES(2)")
        deliver("", password, False)
        deliver("first", secrets.token_hex(24), False)
        deliver("second", password, True)
        records = docker(
            "exec",
            container,
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            "localhost:9094",
            "--topic",
            "secure",
            "--from-beginning",
            "--max-messages",
            "2",
            "--timeout-ms",
            "15000",
        )
        assert [int(json.loads(line)["id"]) for line in records.splitlines()] == [1, 2]
        print(
            "Kafka TLS, mTLS, SASL/PLAIN, failed authentication and client certificate replacement passed"
        )
    finally:
        docker("rm", "-fv", container)


with tempfile.TemporaryDirectory() as directory:
    exercise(Path(directory))
