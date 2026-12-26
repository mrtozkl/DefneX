"""Synchronous PostgreSQL data-plane drill. The test explicitly fences and promotes.
CloudNativePG election itself requires an operator in a Kubernetes test cluster.
"""
import os
import subprocess
import time

if os.environ.get("DEFNEX_TEST_METADATA") != "1" or not __debug__:
    raise SystemExit("Requires disposable PostgreSQL fixtures and assertions enabled")

cid = subprocess.check_output(["docker", "run", "-d", "--rm", "--network", "none",
    "--tmpfs", "/lab:uid=70,gid=70,mode=0700", "--user", "postgres",
    "--entrypoint", "sleep", "postgres:16-alpine", "300"], text=True).strip()


def run(*args):
    return subprocess.check_output(["docker", "exec", cid, *args], timeout=60, text=True).strip()


def sql(port, query):
    return run("psql", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", "-XqAt",
               "-v", "ON_ERROR_STOP=1", "-c", query)


def start(port):
    run("pg_ctl", "-D", f"/lab/{port}", "-l", f"/lab/{port}.log", "-w", "start", "-o",
        f"-p {port} -k /lab -c listen_addresses=127.0.0.1 -c hot_standby=on")


def wait(test):
    for _ in range(40):
        if test():
            return
        time.sleep(0.25)
    raise TimeoutError("Replica did not catch up")


try:
    run("initdb", "--auth=trust", "--no-locale", "-D", "/lab/5432")
    start(5432)
    sql(5432, "CREATE TABLE marker (seq int primary key)")
    for replica in (5433, 5434):
        run("pg_basebackup", "-d", f"host=127.0.0.1 user=postgres port=5432 application_name=node{replica}",
            "-D", f"/lab/{replica}", "-R", "-c", "fast")
        start(replica)
    sql(5432, """ALTER SYSTEM SET synchronous_standby_names='ANY 1 (*)'""")
    sql(5432, "SELECT pg_reload_conf()")
    wait(lambda: sql(5432, "SELECT count(*) FROM pg_stat_replication WHERE sync_state='quorum'") == "2")
    sql(5432, "SET statement_timeout='5s'; INSERT INTO marker VALUES (100)")
    started = time.monotonic()
    run("pg_ctl", "-D", "/lab/5432", "-w", "-m", "immediate", "stop")
    # Both candidates are reachable. Compare durable positions after fencing.
    latest = max((5433, 5434), key=lambda p: int(sql(p, "SELECT pg_last_wal_receive_lsn()-'0/0'::pg_lsn")))
    run("pg_ctl", "-D", f"/lab/{latest}", "-w", "promote")
    assert sql(latest, "SELECT seq FROM marker") == "100"
    # Reattach the remaining replica and wait for synchronous replication
    # before permitting post-failover test writes.
    other = 5434 if latest == 5433 else 5433
    sql(latest, "ALTER SYSTEM SET synchronous_standby_names='ANY 1 (*)'")
    sql(latest, "SELECT pg_reload_conf()")
    sql(other, f"ALTER SYSTEM SET primary_conninfo='host=127.0.0.1 port={latest} user=postgres application_name=other'")
    sql(other, "SELECT pg_reload_conf()")
    wait(lambda: sql(latest, "SELECT count(*) FROM pg_stat_replication WHERE sync_state='quorum'") == "1")
    sql(latest, "SET statement_timeout='5s'; INSERT INTO marker VALUES (101)")
    wait(lambda: sql(other, "SELECT count(*) FROM marker") == "2")
    print(f"Three PostgreSQL processes. Fenced primary, promoted most advanced replica, "
          f"retained acknowledged marker and verified new synchronous write in {time.monotonic()-started:.1f}s")
finally:
    subprocess.run(["docker", "stop", "-t", "1", cid], stdout=subprocess.DEVNULL)
