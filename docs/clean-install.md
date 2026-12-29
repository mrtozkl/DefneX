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

## Local enterprise acceptance tests

Run from the repository root. These opt-in tests use random test credentials, temporary databases and loopback endpoints. Use Docker Desktop or a dedicated Linux Docker host, Python 3, OpenSSL and the binary built above. The examples use a POSIX shell. Set `DEFNEX_TEST_OPENSSL` to the full executable path if needed. The Windows examples can use the same arguments with PowerShell environment variables and a `.exe` suffix.

```sh
bin="$CARGO_TARGET_DIR/debug/defnex"
export DEFNEX_TEST_METADATA=1
docker pull postgres:16-alpine
docker pull apache/kafka:3.9.1
docker pull hashicorp/vault@sha256:268bb80aa9c6d13d65fcfa05c0c268caca068952240a8087291a6ce0b66e3a10
python3 -B scripts/check-acceptance-services.py "$bin" vault siem kafka
DEFNEX_TEST_MONITORING=1 python3 -B scripts/check-observability.py
```

- Vault runs in development mode with TLS and a short-lived read policy for a single KV v2 path. Check that a revoked token and an invalid password leave the old connections intact. The AWS agent is a local test double. Repeat the access checks with institutional IAM and the actual agent.
- The HTTPS SIEM receiver uses a separate SQLite file. It checks signatures, rejects conflicting copies and reconciles the delivery sequence after a PostgreSQL dump is restored into another database. Retention outside the test and the operational response require a separate drill.
- The two Kafka brokers expose only the mTLS and SASL listener to loopback. Their private Docker listener is reserved for fixture administration. An authenticated user with Describe alone must fail to write. The same DefneX reader must see all three records through both leader changes and server certificate replacement.
- The monitoring stack sends notifications only to its private webhook. Validate thresholds and on-call response with the service owner.

### Upgrade the UI and two workers

Use a disposable Minikube Docker profile named `defnex-lab` with a NetworkPolicy-capable CNI and a dynamic storage class. Use an isolated kubeconfig and verify that Calico is ready. The test creates two random namespaces and removes those namespaces on exit. It uses the current chart for both application versions. The external PostgreSQL pod runs outside the chart in the test cluster.

```sh
minikube start -p defnex-lab --driver=docker --cni=calico --keep-context
docker build -t defnex:local-candidate .
docker pull python:3.13-alpine
# Set OLD_TAG to the local tag of the verified v0.1.0 image.
for image in "defnex:$OLD_TAG" defnex:local-candidate postgres:16-alpine python:3.13-alpine
do
  minikube -p defnex-lab image load --daemon "$image"
done
DEFNEX_TEST_CLUSTER=1 python3 -B scripts/check-cluster-upgrade.py defnex-lab "$OLD_TAG" local-candidate
```

Expect both workers to retain their PVC identities and advance their stored checkpoints after downtime. The deliberately changed destination row must survive. Check the PostgreSQL TLS sessions and each pod's individual Secret references. Verify denial by default, then test both the namespace and the pod selector. An allowed anonymous client must receive a login redirect for the UI and HTTP 401 for workspace data.

### Sign in through Keycloak

Install the website dependencies with `npm ci --prefix website`. The test uses local Chrome in headless mode with a temporary trust exception restricted to the generated certificate's public key. It provisions two temporary accounts and a required password plus TOTP flow. Only the OTP execution supplies the MFA reference via the [Keycloak AMR protocol mapper](https://www.keycloak.org/docs/latest/server_admin/).

```sh
docker pull quay.io/keycloak/keycloak@sha256:fb31a59deb46f746f2aaa25adc5da39ceccac4fd22d36a519562b0bf02e8df20
NODE_PATH="$PWD/website/node_modules" DEFNEX_TEST_KEYCLOAK=1 node scripts/check-keycloak.cjs "$bin"
```

Check that the invalid code yields no console session. A viewer can open the panel, receives HTTP 403 for a Kubernetes export and loses access at logout. The unmapped user completes MFA but cannot establish a session.

### Rehearse relational CDC and concurrent DDL

Use `--relational-recovery` with `--oracle` or `--mssql`. The Oracle test enables ARCHIVELOG and supplemental logging in a new Oracle Free container. The SQL Server test requires an authorized acceptance of the Microsoft Developer license and `ACCEPT_EULA=Y` in that process's environment. Run each engine separately on a memory-constrained host.

```sh
python3 -B scripts/check-clean-install.py "$bin" --relational-recovery --oracle
# Only after accepting the SQL Server Developer license for this test
python3 -B scripts/check-clean-install.py "$bin" --relational-recovery --mssql
```

The test holds a two-table transaction open, kills the reader, commits, forces the second destination write to fail and compares the checkpoint before retrying. Audit triggers verify that each pair is written once in a single PostgreSQL transaction. In the reverse direction it checks that a stale catalog approval fails and a schema change while the worker is running blocks the next batch. Rehearse changes under the deployment roles and your DDL scheduling policy. A catalog check cannot serialize concurrent schema changes with a subsequent write.

### Verify retention and catalog recovery

Use PostgreSQL 16 client tools, boto3 with conditional PutObject support and two Linux amd64 binaries named `minio` and `mc` in an isolated directory. The runner checks the hashes of the official [MinIO server](https://github.com/minio/minio/releases/tag/RELEASE.2025-09-07T16-13-09Z) and [client](https://github.com/minio/mc/releases/tag/RELEASE.2025-08-13T08-35-41Z) before starting the server inside Docker. Use these historical versions only for the isolated test.

```sh
python3 -B scripts/check-minio-recovery.py "$bin" "$MINIO_BIN_DIR"
docker compose -f docker-compose.test.yml pull s3
docker pull apache/polaris@sha256:995bc8a05662032b966fb8de4e4fc0c20e08e10eb7cc0f48ee98eb9b1994c101
DEFNEX_TEST_POLARIS=1 python3 -B scripts/check-polaris-recovery.py "$bin"
```

MinIO checks private TLS trust, separate backup and restore permissions, conditional writes, a time-limited compliance lock and a legal hold on a synthetic version. It tests deletion after expiry and release, then verifies the default one-day lock on actual backup objects. The one-day period is never shortened. The test discards the entire temporary service. It restores 25,000 generated audit rows on another server and compares their count and content digest.

The [Polaris test](../scripts/check-polaris-recovery.py) uses the [Apache Polaris local setup](https://polaris.apache.org/guides/quickstart/) with a temporary SeaweedFS endpoint and [direct S3 access](https://polaris.apache.org/releases/1.7.0/configuration/configuring-polaris-for-production/configuring-aws-s3-cloud-storage-specific/). A loopback proxy returns HTTP 503 only for the second table commit. The test checks that only one snapshot is visible, the source checkpoint is absent and the first row can be read back with DefneX. Confirm table histories and reconcile the second table before retrying. This round trip uses the DefneX JSON manifest format. Test external Iceberg clients separately.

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
