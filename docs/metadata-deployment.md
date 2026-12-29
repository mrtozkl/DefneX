# Deploy the DefneX management database

Use a dedicated PostgreSQL database for each independent DefneX installation. Give the UI and all workers for that installation the same connection settings. Keep source and target database credentials separate. Back up the database, local secrets, audit fallback and dead letter queues. Review [versioned workspaces and worker management](metadata-operations.md) before upgrading.

**Before changing an existing installation**, stop all writers and save the current workspace, secrets and checkpoints. Follow the [metadata migration instructions](management.md#migrate-file-checkpoints) before starting any workers. Keep the same pipeline IDs. The standalone Helm default leaves PostgreSQL disabled.

For physical recovery, follow the [WAL archiving, PITR and high availability guide](metadata-resilience.md). It covers the Compose overlay and the separate CloudNativePG release.

## Docker Compose for a new installation

Set three different passwords in the environment using your secret manager. Alternatively, create a private environment file **outside the build directory** and pass it with `docker compose --env-file /protected/defnex.env` on each invocation.

| Variable | Used by |
| --- | --- |
| `DEFNEX_POSTGRES_PASSWORD` | PostgreSQL bootstrap administrator only |
| `DEFNEX_METADATA_PASSWORD` | Application login, also used to create the login on first startup |
| `DEFNEX_UI_PASSWORD` | Local console password |
| `DEFNEX_UI_ROLES` | Required JSON map, for example `{"local:admin":"admin"}` for the default username. Use single quotes around JSON in an env file. |

Run from the repository root.

```sh
docker compose -f compose.metadata.yaml config --quiet
docker compose -f compose.metadata.yaml up -d --build --wait
docker compose -f compose.metadata.yaml ps
docker compose -f compose.metadata.yaml exec metadata psql -U postgres -d defnex -c '\dt defnex.*'
```

Open [the local console](http://127.0.0.1:8080) and sign in as `admin`. Override `DEFNEX_UI_USER` or `DEFNEX_UI_PORT` if necessary. PostgreSQL has no published port. The UI waits for the database health check. The compose project owns two named volumes, `metadata-data` and `ui-data`. Keep the project name stable. Use `docker compose -f compose.metadata.yaml stop` to stop both services without losing state.

## Helm

Deploy an image built with metadata support. Use release values to specify the image, initial workspace, persistence and credentials. Replace the sample jobs with your own or set `workspace.jobs: []` for a new installation with no workers. Helm determines which worker deployments exist. In managed mode the ConfigMap seeds the first workspace only. Subsequent changes to the ConfigMap do not publish a new version. Use the console or `metadata workspace-import` to publish revisions. Each pod must have the relevant secret bindings. A credential written on the UI volume alone is unavailable to separate worker pods.

Every UI installation requires a login and an explicit role policy. Create a dedicated Secret named `defnex-console` with `DEFNEX_UI_PASSWORD` and `DEFNEX_UI_ROLES` for the local examples below. Use the JSON map above. Without a password Secret name local mode looks for `<fullname>-ui-login`. You can supply the role key separately through `controlPlane.auth.rolesSecret`. For LDAP-only deployments configure that Secret or [LDAP group assignments](permissions.md#ldap-group-permissions). OIDC reads roles from its [own Secret](enterprise-controls.md#oidc-sign-in-with-mandatory-mfa).

Keep passwords and credential-bearing URIs out of workspace ConfigMaps. Use connection placeholders backed by Secret keys. Helm and the console export give each worker individual Secret key references. With `workspace.rawToml`, set `secretKeys` on each job, including an empty list when none are needed. Use separate per-job `credentialSecret`, `snapshotKeySecret` and `dlqKeySecret` values where required. Restrict access to the UI service, which can manage all connections. Recreate existing pods and inspect the rendered environment before enabling traffic.

### Control plane network access

The chart creates a NetworkPolicy with no inbound peers by default. For local administration, use `kubectl port-forward` with a dedicated account and the [console sign-in policy](console-security.md). For ingress, identify the actual controller pods before upgrading. The example grants TCP port 8080 only to pods matching both selectors in the same rule.

```yaml
controlPlane:
  networkPolicy:
    enabled: true
    allowedClients:
      - namespace: gateway
        podLabels:
          app: ingress
```

Configure TLS at the gateway. With the policy enabled, Helm rejects an ingress without an allowed client. Check that the CNI enforces NetworkPolicy and review other policies selecting the UI, since grants are additive. From an unrelated pod, verify that the connection fails. Through the gateway, check that an anonymous visitor sees only sign-in and that an authenticated account without a role cannot open the panel.

Before upgrading, move each structured password, URI, connection string, access key and Polaris client secret into the workspace Secret. Use a whole-field reference such as `password: "${DEFNEX_DB_SRC_PASSWORD}"`. The UI receives individual connection keys instead of importing the whole Secret. For `workspace.rawToml`, inspect the rendered ConfigMap for embedded credentials and list the required UI keys in `workspace.secretKeys`. Specify each worker's keys separately in the job's `secretKeys` list.

### Bundled instance

Provision a dedicated Kubernetes Secret named `defnex-management` in the release namespace through your secret manager. It needs two distinct keys, `postgres-password` for bootstrap and `app-password` for DefneX. Keep this Secret separate from the workspace Secret. Merge the following into the release values.

```yaml
controlPlane:
  auth:
    enabled: true
    passwordSecret: defnex-console
metadataPostgres:
  mode: bundled
  existingSecret: defnex-management
  bundled:
    size: 5Gi
    storageClass: ""
```

The chart provisions a single PostgreSQL 16 Alpine pod, an internal Service and a retained volume claim. The storage class must support a writable volume for group 70. The NetworkPolicy allows database ingress from this release's UI and workers. Check that the cluster network plugin enforces NetworkPolicy. Both bundled deployments use **unencrypted database transport** on a private network. Use external mode with TLS when encryption or automatic database failover is required.

### External PostgreSQL

Create a dedicated database and application login. The login needs `CONNECT` and `CREATE` on the database to create and manage its schema. Put the matching password in the `app-password` key of the dedicated Secret. Use a direct or session-pooled connection. Transaction pooling cannot preserve session locks.

```yaml
controlPlane:
  auth:
    enabled: true
    passwordSecret: defnex-console
metadataPostgres:
  mode: external
  existingSecret: defnex-management
  external:
    host: pg.internal.example
    port: 5432
    database: defnex
    user: defnex
    tls: true
    caSecret: defnex-management-ca
```

For a private CA, create the CA Secret with the certificate under `ca.crt`. Omit `caSecret` when the server certificate chains to a system trust root. Use the server name on the certificate. The chart passes the settings and CA to both UI and worker pods.

## Isolated deployment tests

Run the checks from the repository root after building `defnex`. Both checks use disposable resources. No production secrets, CA files or Kubernetes contexts are required.

```sh
cargo build --locked -p replicator-cli --bin defnex
DEFNEX_TEST_METADATA=1 python3 -B scripts/check-metadata-tls.py target/debug/defnex
DEFNEX_TEST_KIND=1 python3 -B scripts/check-metadata-kind.py target/debug/defnex
# Include the Linux runtime to exercise a real worker handover.
docker build --target runtime -t defnex:kind-test .
DEFNEX_TEST_KIND=1 python3 -B scripts/check-metadata-kind.py target/debug/defnex defnex:kind-test
```

- [TLS check](../scripts/check-metadata-tls.py) requires Docker and OpenSSL. Set `DEFNEX_TEST_OPENSSL` to the executable path if needed. It creates a temporary private CA and a PostgreSQL instance on a random loopback port. The client must accept the correct server identity, reject a plaintext server, missing or unrelated trust roots, invalid CA input, an incorrect subject alternative name and an expired certificate, then reconnect when the valid certificate is restored. No CA is installed into the system trust store.
With a local image argument the test loads the worker image, enables logical replication on the disposable database and starts primary and standby Pods. It interrupts the standby's monitoring session and verifies that it reconnects while the owner keeps running. Then it kills the primary worker container and verifies the takeover ID, newer target epoch, two checkpoints and two distinct writes. Finally it records a stop during a second disconnect and checks that the standby disarms. This test runs on a single node. See the [multi-node drill](metadata-resilience.md#drill-acceptance) for CloudNativePG election and loss of an entire node.

- [Kubernetes check](../scripts/check-metadata-kind.py) requires Docker, Helm 3, kubectl and [kind v0.30.0](https://github.com/kubernetes-sigs/kind/releases/tag/v0.30.0). It creates a single-node [kind cluster](https://kind.sigs.k8s.io/docs/user/quick-start/) with a private kubeconfig, installs the chart's bundled database without UI or workers, then runs the local CLI through a loopback port forward. A Helm upgrade changes the PostgreSQL pod's CPU request and installs the Grafana ConfigMap. After upgrade and rollback the pod identity must change, the same volume must remain bound, and the saved retention policy must survive. The cluster is removed on exit.

These checks exercise a release configuration change within the current chart. Validate actual version changes, storage policies, network enforcement and the organization's certificate chain in a staging installation before a production rollout.

## Optional S3 or MinIO log export

Use a dedicated bucket or prefix for each installation. Provision it before enabling export. The UI needs permission to put and read objects under that prefix so it can verify the uploaded gzip files. Allow the UI to reach the storage endpoint over HTTPS. PostgreSQL retains its archive copies by default. [Cleanup](metadata-operations.md#clean-up-postgresql-archives-and-place-holds) is a separate opt-in with schema version 5 or later. Configure object retention and access restrictions at the bucket. DefneX needs no object delete permissions. The [retention policy](metadata-operations.md#configure-log-retention) controls the schedule.

Configure the following variables on the UI. Omit unused keys entirely. To leave export disabled, omit all archive settings.

| Variable | Value |
| --- | --- |
| `DEFNEX_ARCHIVE_S3_BUCKET` | Required bucket name, such as `defnex-archive` |
| `DEFNEX_ARCHIVE_S3_ACCESS_KEY_ID` | Required access key ID from the secret manager |
| `DEFNEX_ARCHIVE_S3_SECRET_ACCESS_KEY` | Required secret access key from the secret manager |
| `DEFNEX_ARCHIVE_S3_SESSION_TOKEN` | Session token for temporary credentials |
| `DEFNEX_ARCHIVE_S3_REGION` | Signing region, defaults to `us-east-1` |
| `DEFNEX_ARCHIVE_S3_PREFIX` | Object key prefix, defaults to `defnex/logs` |
| `DEFNEX_ARCHIVE_S3_ENDPOINT` | Custom HTTPS origin, for example `https://minio.internal.example:9000`. Omit for AWS S3 |
| `DEFNEX_ARCHIVE_S3_PATH_STYLE` | Defaults to `true` for a custom endpoint and `false` for AWS |
| `DEFNEX_ARCHIVE_S3_CA_FILE` | Optional path to a PEM CA bundle inside the container. Helm sets the path when `archiveS3.caSecret` is configured |

**Compose.** Set the variables in the protected environment used for `compose.metadata.yaml`. Compose passes them to the UI only. For a private CA, use a Compose override to mount the certificate read-only at the container path in `DEFNEX_ARCHIVE_S3_CA_FILE`. Use `docker compose -f compose.metadata.yaml config --quiet` to validate the settings without printing credentials.

**Helm.** Create a dedicated Secret in the release namespace using the variable names above as keys, excluding `DEFNEX_ARCHIVE_S3_CA_FILE`. The UI reads only the listed keys. Keep these settings out of the workspace Secret shared with workers. Merge the following values into a release with the UI and bundled or external management PostgreSQL enabled.

```yaml
archiveS3:
  existingSecret: defnex-log-export
  caSecret: defnex-object-store-ca
```

For a private CA, put the PEM bundle in the `ca.crt` key of the CA Secret. Omit `archiveS3.caSecret` for a publicly trusted certificate. After rotating credentials, recreate the UI containers or restart the UI deployment so every replica reads the new values. Check **Operations → Log retention** for the export status.

With `prometheus.alerts.enabled=true`, the chart adds `DefnexLogExportFailed` for this UI service. It fires when `defnex_log_export_failed` stays at 1 for `prometheus.alerts.unavailableFor` after a failed export or a configuration error. The managed UI also reports `DefnexLogCleanupFailed` for failed or overdue cleanup, including when the S3 Secret is missing after cleanup was enabled.

## Optional database backup job

Use the [backup and recovery guide](metadata-backup.md) to configure a dedicated backup destination, run an isolated restore drill and then enable the Compose `backup` profile or Helm `metadataBackup` CronJob. Both require the separate Dockerfile target `backup`. The optional agent executes requests from **Backups** in the authenticated console. Keep `DEFNEX_BACKUP_S3_*` and `DEFNEX_RECOVERY_*` credentials out of UI and worker Secrets. Existing installations keep their current schedules until an operator enables the backup job.

## Operations

- The [PostgreSQL image](https://github.com/docker-library/docs/blob/master/postgres/README.md#initialization-scripts) runs [bootstrap.sql](../charts/defnex/files/bootstrap.sql) only on an empty data directory. It uses [psql environment variables](https://www.postgresql.org/docs/16/app-psql.html) to create the non-superuser login `defnex` without storing passwords in manifests or SQL files.
- To rotate the management database login, stop the writers, update the password in PostgreSQL and in your secret manager, then recreate the affected containers or pods. Changing the bootstrap environment alone leaves existing role passwords unchanged. Managed jobs support [live rotation of source and target PostgreSQL passwords](console-security.md#live-postgresql-password-rotation).
- Back up the PostgreSQL database and workspace together. Test restores in isolation. A retained volume alone cannot recover a lost disk. Keep data and role backups protected and check source retention before resuming after a restore.
