# Clean installation and recovery tests

Run from the repository root using Python 3.10+, a Rust toolchain and Docker with Linux containers. The test runner creates disposable databases with random passwords, jobs and checkpoints. It discards inherited DefneX settings. It removes the resources it creates when it exits normally, including after a failed assertion. There is no global cleanup command. Allow room for the Rust build, Docker layers and database images.

## Build and verify

Use an unused directory for the build. These commands use a POSIX shell. On Windows set `$env:CARGO_TARGET_DIR` in PowerShell and append `.exe` to the CLI path.

```sh
export CARGO_TARGET_DIR="$(mktemp -d)"
cargo build --locked --bin defnex
cargo test --locked --workspace
docker build --no-cache --target runtime -t defnex:clean-test .
python3 -B scripts/check-clean-install.py "$CARGO_TARGET_DIR/debug/defnex" \
  --mongo --kafka --image defnex:clean-test --hours 0.003
```

The default run checks installation into an empty PostgreSQL 16 database, repeat initialization, encrypted copy, restart, CDC, the authenticated console scheduler, schema changes, incremental reports and reviewed repairs. It checks a failing repair transaction and invalid or repeated approvals. A guarded worker detects nullable-column, constraint and trigger changes before delivery. The test forces a checkpoint failure after a destination commit and cuts the management connection while leaving the other endpoints reachable. It checks that the old process is still running when its replacement is refused. A trigger verifies six writes for six source rows after reconciliation. The final comparison holds exported snapshots while a worker commits newer data and rejects the newer target receipt when the older LSN is requested. The [CI workflow](../.github/workflows/ci.yml) uses the Linux executable from the scanned image.

The history test installs pg_walinspect only in the disposable cluster. It accepts a source snapshot exported immediately after the commit and rejects a later snapshot at the same claimed LSN. The SQL Server, Oracle and MongoDB tests inject a failed destination write, a lost checkpoint and a competing destination epoch. The fixture edits a business value between commit and restart and requires it to survive replay. It also checks that the old worker stops before changing that value again.

### Additional test services

Use any combination of the following flags. Test services publish loopback ports only. Some Kafka and MongoDB fixtures allow unauthenticated access. MongoDB tests also create a temporary user and exercise a URI with rotating credentials. Use a trusted test machine.

The Kafka checks require OpenSSL 1.1.1 or newer on the host. Set `DEFNEX_TEST_OPENSSL` to the executable if needed. The runner also checks the default Git for Windows installation. Two brokers require both a client certificate and SASL/PLAIN. The test rejects a missing certificate and an incorrect password, changes partition leaders and rotates server and client certificates. It verifies three records across new client processes. Test long-lived reconnections separately in your cluster.

The Linux CI job also runs the following checks from the repository root with the debug binary built.

- `node scripts/check-oidc.cjs target/debug/defnex` uses a temporary HTTPS issuer, a proxy and the real console. It checks issuer trust, MFA, assigned roles, single-use callbacks and logout.
- `DEFNEX_TEST_COUCHBASE=1 python3 -B scripts/check-couchbase-target.py` creates a temporary Couchbase node on loopback port 11210 and checks that a partial write stops delivery.
- With a disposable Compose S3 service on loopback port 19000, the `postgres:16-alpine` image and PostgreSQL 16 tools installed, run `DEFNEX_TEST_METADATA=1 DEFNEX_TEST_S3_ENDPOINT=127.0.0.1:19000 python3 -B scripts/check-disaster-recovery.py target/debug/defnex`. The [recovery drill](metadata-backup.md#rehearse-loss-of-the-management-server) uses its own database containers and bucket. Discard the temporary S3 volume after testing.

| Flag | Coverage |
| --- | --- |
| `--oracle` | Oracle Free 23.9, snapshot SCN, source identity guard, parallel apply and transactional receipts |
| `--mssql` | SQL Server 2022 Developer, CDC capture, snapshot isolation and transactional receipts. Requires prior acceptance of Microsoft's terms and `ACCEPT_EULA=Y` in the environment |
| `--mongo` | MongoDB 7 replica set, initial copy from the oplog timestamp, restart, credential changes, guarded delivery and recovery |
| `--couchbase` | Couchbase Community 7.6.2, default collection and DCP handoff boundary. Requires free loopback port 11210 |
| `--kafka` | Kafka 3.9.1, three partition jobs, two live members, abrupt member loss, 180 records, resumable topic copy, mTLS and SASL/PLAIN |
| `--image IMAGE` | Linux worker, full checkpoint disk, recovery using the last valid checkpoint and a target receipt, SIGKILL, network isolation, load and SIGTERM during an active transaction |

The disk test fills a 4 KiB container tmpfs. The previous checkpoint is verified and saved before that mount disappears. The network test disconnects one disposable worker, confirms that no changes arrive, waits for PostgreSQL to release its old slot and restarts the worker. These are explicit restarts. The test database uses a 12-second WAL sender timeout.

## Extended PostgreSQL run

```sh
python3 -u -B scripts/check-clean-install.py "$CARGO_TARGET_DIR/debug/defnex" \
  --image defnex:clean-test --soak-only --hours 168 --stop-file target/stop-soak
```

Use a new, absent stop path. Creating that file requests a stop at the next load cycle. The private test has no published ports. It runs one PostgreSQL instance and one active replication process, each limited to one CPU and 512 MiB. The source and target are separate tables in the same disposable instance. Keep Docker and the machine running. Terminating Python by force or losing Docker can interrupt automatic cleanup. The log identifies the private network and containers.

The run starts with fault injection, then updates 100 keys every five seconds in runs of at least one hour. It verifies the destination after each transaction, logs progress every five minutes and records the 72-hour and 168-hour milestones separately. A stalled load generator or missing updates fail the run. It finishes with a SIGTERM and restart check. This is a sustained correctness test at a fixed rate. It does not measure production throughput. A short run only tests the procedure.

### Check an interrupted run

Record the source commit, immutable image ID, start time and test process ID. Keep separate progress and error logs for each attempt. If the progress log stops advancing for more than ten minutes, check the process and the two container IDs from the log. Compare their start and exit times with the Docker engine and host event logs in the same time zone. A container exit time can reflect the next engine startup. An empty error log alone does not establish success.

Run on a host where Docker can stay available for the whole interval. An interruption over 90 seconds invalidates continuity. Preserve the previous milestones, start a fresh 168-hour attempt and require both the final milestone and the clean restart result before accepting it.
