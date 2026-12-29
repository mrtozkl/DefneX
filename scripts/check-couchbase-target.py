"""Check partial target writes against a new loopback Couchbase instance only."""
import os
import re
import secrets
import subprocess
import time

if not __debug__ or os.getenv("DEFNEX_TEST_COUCHBASE") != "1":
    raise SystemExit("Set DEFNEX_TEST_COUCHBASE=1 to launch a disposable instance")
env = {k: v for k, v in os.environ.items() if not k.startswith("DEFNEX_")}
env["DEFNEX_TEST_CB_PASSWORD"] = secrets.token_hex(24)


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=180).strip()


# The node advertises its own KV port. Refuse a collision instead of attaching
# to a pre-existing listener or reusing a persistent bucket.
image = "couchbase/server@sha256:982c411ee10f27591acc0fa93bea0396be8be4ef0fa31308afaa85531943dbac"  # community-7.6.2
cid = docker("run", "-d", "-p", "127.0.0.1:11210:11210", image)
assert re.fullmatch(r"[a-f0-9]{64}", cid)
try:
    assert docker("port", cid, "11210/tcp") == "127.0.0.1:11210"
    for _ in range(120):
        if subprocess.call(["docker", "exec", cid, "curl", "-fsS", "http://127.0.0.1:8091/pools"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10) == 0:
            break
        time.sleep(1)
    else:
        raise TimeoutError("Couchbase did not become available")

    def admin(cmd):
        result = subprocess.run(["docker", "exec", "-e", "DEFNEX_TEST_CB_PASSWORD", cid, "sh", "-c",
                                 "/opt/couchbase/bin/couchbase-cli " + cmd],
                                env=env, capture_output=True, timeout=150)
        if result.returncode:
            raise RuntimeError("Couchbase fixture initialization failed")

    admin('cluster-init -c 127.0.0.1 --cluster-username Administrator --cluster-password "$DEFNEX_TEST_CB_PASSWORD" '
          '--services data --cluster-ramsize 512')
    admin('bucket-create -c 127.0.0.1 -u Administrator -p "$DEFNEX_TEST_CB_PASSWORD" '
          '--bucket items --bucket-type couchbase --bucket-ramsize 128 --bucket-replica 0 --wait')
    name = "couchbase::target::tests::live_couchbase_partial_chain"
    result = subprocess.run(["cargo", "test", "--locked", "-p", "replicator-connectors", "--lib", name,
                             "--", "--ignored", "--exact", "--color", "never"], env=env,
                            stdout=subprocess.PIPE, text=True, timeout=480)
    print(result.stdout.replace(env["DEFNEX_TEST_CB_PASSWORD"], "***"))
    assert result.returncode == 0 and f"test {name} ... ok" in result.stdout
finally:
    docker("rm", "-fv", cid)
