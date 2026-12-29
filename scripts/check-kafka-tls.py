"""Real Kafka 3.9 mTLS and SASL/PLAIN with rotating short-lived fixture certificates."""

import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import ssl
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
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout",
        "ca.key",
        "-out",
        "ca.crt",
    )
    for name in ["server", "renewed", "first", "second"]:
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
        role = "serverAuth\nsubjectAltName=IP:127.0.0.1" if name in ("server", "renewed") else "clientAuth"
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
    for name in ("server", "renewed"):
        (path / (name + ".pem")).write_bytes(
            (path / (name + ".key")).read_bytes() + (path / (name + ".crt")).read_bytes()
        )


def exercise(tmp):
    extended = os.getenv("DEFNEX_TEST_KAFKA_ACL") == "1"
    reader = None
    certificates(tmp)
    endpoint = docker("port", pg, "5432/tcp")
    assert re.fullmatch(r"127\.0\.0\.1:[0-9]+", endpoint)
    image = "apache/kafka:3.9.1"
    cluster = docker("run", "--rm", "--network", "none", "--entrypoint",
                     "/opt/kafka/bin/kafka-storage.sh", image, "random-uuid").splitlines()[-1]
    assert re.fullmatch("[a-zA-Z0-9_-]{22}", cluster)
    network = "defnex-auth-" + secrets.token_hex(8)
    addresses, nodes = [], []

    def broker(node):
        with socket.socket() as port:
            port.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{port.getsockname()[1]}"
        addresses.append(address)
        roles = "broker,controller" if node == 1 else "broker"
        control = ",CONTROLLER://:9093" if node == 1 else ""
        props = f"""node.id={node}
process.roles={roles}
listeners=AUTH://:9092,INTERNAL://:9094{control}
advertised.listeners=AUTH://{address},INTERNAL://broker-{node}:9094
listener.security.protocol.map=AUTH:SASL_SSL,CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
controller.quorum.voters=1@broker-1:9093
auto.create.topics.enable=false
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
        if extended:
            props = props.replace('user_worker="{password}";'.format(password=password),
                                  f'user_worker="{password}" user_reader="{password}" user_observer="{password}";')
            props += "authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer\nsuper.users=User:ANONYMOUS\n"
        (tmp / "fixture.properties").write_text(props)
        cid = docker("create", "--network", network, "--network-alias", f"broker-{node}",
                     "-p", address + ":9092", "-e", "KAFKA_HEAP_OPTS=-Xms192m -Xmx384m",
                     "--entrypoint", "/bin/bash", image, "-ec",
                     "cd /opt/kafka/bin && { test -f /tmp/fixture-kraft/meta.properties || "
                     f"./kafka-storage.sh format -t {cluster} -c /tmp/fixture.properties; "
                     "} && exec ./kafka-server-start.sh /tmp/fixture.properties")
        assert re.fullmatch("[0-9a-f]{64}", cid)
        nodes.append(cid)
        for filename in ["server.pem", "ca.crt", "fixture.properties"]:
            docker("cp", str(tmp / filename), cid + ":/tmp/" + filename)
        docker("start", cid)
        return cid

    def wait_tls(node, cert):
        context = ssl.create_default_context(cafile=str(tmp / "ca.crt"))
        context.load_cert_chain(str(tmp / "first.crt"), str(tmp / "first.key"))
        expected = ssl.PEM_cert_to_DER_cert((tmp / (cert + ".crt")).read_text())
        for _ in range(60):
            if docker("inspect", "-f", "{{.State.Running}}", nodes[node]) != "true":
                raise RuntimeError(docker("logs", nodes[node])[-600:].replace(password, "***"))
            try:
                with socket.create_connection(("127.0.0.1", int(addresses[node].split(":")[1])), 3) as raw:
                    with context.wrap_socket(raw, server_hostname="127.0.0.1") as stream:
                        assert stream.getpeercert(binary_form=True) == expected
                        return
            except ssl.SSLCertVerificationError:
                raise
            except OSError as exc:
                last = str(exc)
                time.sleep(1)
        tail = docker("logs", "--tail", "8", nodes[node]).replace(password, "***")
        raise TimeoutError(f"Broker {node+1} TLS listener unavailable ({last}): {tail[-700:]}")

    def wait_leader(leader, both=True):
        for _ in range(12):
            info = docker(*tools, "--describe", "--topic", "secure")
            match = re.search(r"Leader:\s*(\d+)\s+Replicas:\s*2,1\s+Isr:\s*([\d,]+)", info)
            if match and (not leader or match[1] == str(leader)):
                if not both or set(match[2].split(",")) == {"1", "2"}:
                    return
            time.sleep(1)
        raise AssertionError("Unexpected partition state: " + info[-350:])

    docker("network", "create", network)
    try:
        container = broker(1)
        alternate = broker(2)
        wait_tls(0, "server")
        wait_tls(1, "server")
        tools = ["exec", container, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9094"]
        docker(*tools, "--create", "--topic", "secure", "--replica-assignment", "2:1")
        wait_leader(2)
        sql(
            """CREATE TABLE secure_in(id int PRIMARY KEY);
CREATE PUBLICATION secure_pub FOR TABLE secure_in;
SELECT pg_create_logical_replication_slot('secure_slot','pgoutput');
INSERT INTO secure_in VALUES(1);"""
        )

        if extended:
            # Only the isolated, unpublished inter-broker listener is used for administration.
            acl = ["exec", container, "/opt/kafka/bin/kafka-acls.sh",
                   "--bootstrap-server", "localhost:9094", "--add", "--topic", "secure"]
            docker(*acl, "--allow-principal", "User:worker", "--operation", "Write")
            docker(*acl, "--allow-principal", "User:reader", "--operation", "Read")
            docker(*acl, "--allow-principal", "User:observer", "--operation", "Describe")
            sql("CREATE TABLE secure_out(id bigint PRIMARY KEY)")
            (tmp / "reader.toml").write_text(f"""pipeline_id="secure_reader"
[engine]
snapshot_mode="cdc_only"
batch_size=1
batch_timeout_ms=100
[checkpoint]
path="reader.json"
[source]
engine="kafka"
brokers={json.dumps(addresses)}
topic="secure"
partitions=[0]
sasl_username="reader"
sasl_password="${{BROKER_PASSWORD}}"
[source.tls]
enabled=true
ca_cert_path="ca.crt"
client_cert_path="first.crt"
client_key_path="first.key"
[target]
engine="postgres"
host="127.0.0.1"
port={endpoint.split(':')[1]}
database="postgres"
username="postgres"
password="${{POSTGRES_PASSWORD}}"
auto_create_target=false
[[mappings]]
source_name="secure"
target_namespace="public"
target_name="secure_out"
key_columns=["id"]
""")
            reader = sp.Popen([binary, "run", "--config", "reader.toml", "--max-batches", "3"],
                              env=dict(os.environ, BROKER_PASSWORD=password), cwd=tmp,
                              stdout=sp.DEVNULL, stderr=sp.PIPE)

        def consumed(count):
            if not reader:
                return
            for _ in range(40):
                if sql("SELECT count(*) FROM secure_out") == str(count):
                    print("Long-lived reader observed", count, flush=True)
                    return
                if reader.poll() is not None:
                    break
                time.sleep(1)
            if reader.poll() is not None:
                raise AssertionError(reader.stderr.read().decode(errors="replace").replace(password, "***")[-480:])
            raise TimeoutError("Reader did not catch up")

        def deliver(name, secret, expected, user="worker"):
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
brokers={json.dumps(addresses)}
topic="secure"
sasl_username="{user}"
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
            if user == "observer":
                assert not expected and not (tmp / "secure.json").exists()
                assert b"Kafka delivery outcome unknown" in result.stderr + result.stdout, result.stderr[-200:]
                print("Authenticated describe-only account denied write", flush=True)
            elif not expected:
                assert b"Kafka connect" in result.stderr + result.stdout
                reason = "Invalid username or password" if name else "SSL handshake failed"
                assert any(reason in docker("logs", cid) for cid in nodes), f"Expected broker to reject login ({reason})"

        if extended:
            deliver("first", password, False, "observer")
        deliver("first", password, True)
        consumed(1)
        sql("INSERT INTO secure_in VALUES(2)")
        deliver("", password, False)
        deliver("first", secrets.token_hex(24), False)
        # Stop only the preferred leader. Deliver with the other broker,
        # then force a real reconnect using a new leaf under the same CA.
        docker("stop", "-t", "20", alternate)
        wait_leader(1, both=False)
        deliver("second", password, True)
        consumed(2)
        docker("cp", str(tmp / "renewed.pem"), alternate + ":/tmp/server.pem")
        docker("start", alternate)
        wait_tls(1, "renewed")
        wait_leader(None)
        docker("exec", container, "/opt/kafka/bin/kafka-leader-election.sh",
               "--bootstrap-server", "localhost:9094", "--election-type", "preferred",
               "--topic", "secure", "--partition", "0")
        wait_leader(2)
        sql("INSERT INTO secure_in VALUES(3)")
        deliver("second", password, True)
        consumed(3)
        if reader:
            assert reader.wait(timeout=15) == 0
            assert sql("SELECT array_agg(id ORDER BY id) FROM secure_out") == "{1,2,3}"
        offsets = docker("exec", container, "/opt/kafka/bin/kafka-get-offsets.sh",
                         "--bootstrap-server", "localhost:9094", "--topic", "secure")
        assert "secure:0:3" in offsets.splitlines(), offsets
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
            "3",
            "--timeout-ms",
            "15000",
        )
        assert [int(json.loads(line)["id"]) for line in records.splitlines()] == [1, 2, 3]
        print(
            "Two Kafka brokers, mTLS, SASL/PLAIN, failed authentication, leader change and certificate rotation passed"
        )
    finally:
        if reader and reader.poll() is None:
            reader.kill()
            reader.wait(timeout=15)
        if nodes:
            docker("rm", "-fv", *reversed(nodes))
        docker("network", "rm", network)


with tempfile.TemporaryDirectory() as directory:
    exercise(Path(directory))
