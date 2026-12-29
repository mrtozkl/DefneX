# Upgrading DefneX

## Upgrade to 0.2.0

This version makes console authentication and explicit role grants mandatory, including for local installations. Keep v0.1.0 consoles isolated while you prepare the upgrade.

1. Stop writers and preserve the workspace, Secrets, checkpoints and volumes as described below. Verify a separate management database backup before migrating from schema 11 to 12. Keep job IDs and checkpoint locations stable.
2. Configure a [login provider and role policy](console-security.md#mandatory-sign-in). For a local administrator, set `DEFNEX_UI_PASSWORD` and `DEFNEX_UI_ROLES='{"local:admin":"admin"}'` with the default username. Remove any explicit `DEFNEX_AUTH_ENABLED=false`. The default listener is `127.0.0.1`. Console metrics require a session.
3. For Helm, prepare [the ingress allowlist and per-job Secret keys](metadata-deployment.md#control-plane-network-access). Use a whole-field reference for each connection credential. Verify that S3 destinations permit conditional writes and reads under a dedicated prefix.
4. [Verify the signed files](release-security.md#signed-artifacts) before loading `image.tar.gz`. Docker loads the scanned image under its commit tag. Tag that exact image as `defnex:0.2.0` or override the repository and tag with your approved deployment image. The backup image is built separately.
5. With old writers stopped, run `defnex metadata init` against the managed database if enabled. Verify the reported schema and checkpoints. Start the new console without automatic job startup. Check anonymous access, a mapped account, a denied operation and logout. Review pending deliveries before restarting workers. Check the first committed batch against the target.

Keep the verified backup for rollback. Never start an older writer on the migrated database without checking compatibility. Reconcile destination writes and missing holds before restoring older metadata.

## PostgreSQL version compatibility

DefneX 0.2.0 uses PostgreSQL 16 for its bundled management database, backup tools, recovery tests and Helm defaults. Keep those components on the same major version. A newer server image cannot upgrade an existing PostgreSQL 16 data directory by itself.

Plan a major upgrade separately. Review the [official container volume layout](https://github.com/docker-library/docs/blob/master/postgres/README.md#pgdata) and [PostgreSQL upgrade procedures](https://www.postgresql.org/docs/current/upgrading.html). Rehearse on a copy with matching backup tools and a fresh destination volume. Verify a restore, checkpoints, worker ownership, archived logs and rollback before switching any writers. Retain the original volume until the migration is accepted.

When using [management PostgreSQL](management.md), back up the dedicated database separately with all writers stopped. Verify each central cursor with `defnex metadata checkpoint --job JOB_ID`. The offline check below covers local files only and may see stale pre-migration files. Follow the [checkpoint migration and rollback procedure](management.md#migrate-file-checkpoints) when switching storage backends.

A replacement binary can only reuse files that survive the replacement. Keep the service working directory, configuration path, job IDs, checkpoint paths, environment and mounts stable. Keep the old binary or image digest until the new version has passed the checks below.

## Before switching versions

1. Stop writers, including UI-managed jobs and independent workers. Wait for shutdown and prevent edits while copying files. Keep an independent snapshot of the persistent volumes.
2. Run the **candidate binary** in the same working directory, with the same mounted paths, account and environment as the service. Relative checkpoint and secret file paths are relative to the process working directory. Use a new backup directory each time, outside the install tree.
3. Compare the reported job IDs, checkpoint paths and batch sequences with the old installation. Investigate missing or backup-only cursors before starting replication.

For a UI workspace or a worker using a workspace, run the following command with your actual paths.

```sh
/opt/defnex-next/defnex upgrade-check \
  --workspace /etc/defnex/defnex.toml --secrets /etc/defnex/secrets.env \
  --require-checkpoints --backup-dir /backups/defnex-before-upgrade
```

For a standalone worker, use `--config /etc/defnex/pipeline.toml` in place of `--workspace`. Omit `--secrets` if credentials are provided entirely by the environment or external files. Use `--job JOB_ID` with a workspace to check one worker's mounted checkpoint. By default the check includes paused jobs. Omit `--require-checkpoints` for new jobs that have never committed a batch. Missing cursors then appear as `missing`.

The command reads local configuration, resolves references and validates the selected cursor's schema, checksum, pipeline ID and engine. It compares PostgreSQL slots, Kafka topics and S3 buckets where recorded. A missing primary can use a valid `.bak`. A corrupt primary fails preflight so an operator can assess replay before rollout. A future primary schema blocks normal startup of the affected pipeline even if a previous backup is readable. Never reset a checkpoint as part of an upgrade.

No database connection is made. The check cannot establish source log retention, target schema compatibility, replay safety, or that the source behind a host name has stayed the same. Review the [source-specific recovery notes](recovery.md#initial-copy-and-recovery) before moving older S3 or Iceberg cursors.

## What is preserved

- Unversioned workspace and single-pipeline TOML use schema 1. The UI writes `schema_version = 1` on an explicit save. Loading and checking leave the files unchanged. Unsupported versions, unknown settings and a single-pipeline file passed as a workspace fail validation. Review obsolete or misspelled options before rollout.
- The UI stages files beside their destinations and keeps the previous workspace as `<config>.defnex.bak`. An explicit save can reformat TOML and remove comments. Unchanged placeholder bindings stay in place. A changed credential is appended under a free key before publishing the new TOML. An interrupted save can leave an unused key. Old credentials remain available for rollback. Retire unused keys after the rollback window and restrict access to backups as you would to the originals.
- With `--backup-dir`, the check copies the original TOML, the supplied local secrets file, and each selected checkpoint and its existing `.bak`. Only use a backup containing the final `manifest.json`. It records the working directory and original paths. Existing backup directories are refused.
- Preserve external secret providers, TLS files, authentication and role settings, session keys, DLQ files, audit logs, service definitions and deployment values separately. A configuration backup does not capture those resources or any database rows.

## Installation types

**Binary and service installs.** Replace only the executable. Preserve the working directory and existing arguments. On configured services add `ui --require-existing` alongside the original UI flags to fail startup on a missing or invalid workspace or unresolved secret. Leave off `--auto-start` for the first inspection. On Windows use the same service identity and paths and stop the service before replacing its executable.

**Docker.** The default image uses a workspace named `/etc/defnex/pipeline.toml`, local secrets at `/etc/defnex/secrets.env`, and working directory `/var/lib/defnex`. Reattach both persistent directories to the replacement container, plus any custom paths. The UI needs writable directories for atomic renames. Individual file mounts and read-only ConfigMaps are unsuitable for UI saves. If files are still in the old container's writable layer, copy them out and verify them before removing the container. A fresh volume will not contain the old files.

**Helm.** Keep the release name, namespace, job IDs, PVCs, storage settings and Secret references stable. The chart's ConfigMap is read-only. In file mode, manage the workspace through Helm values or `workspace.rawToml`. With management PostgreSQL, the ConfigMap seeds the first revision. Use [versioned publication and rollback](metadata-operations.md) for later changes and provision credential references on each pod. Back up the actual release values and Secrets privately and snapshot the PVCs. Compare rendered settings and claim names before upgrading. For an image-only upgrade with the same chart settings, use `helm upgrade RELEASE ./charts/defnex -n NAMESPACE --reuse-values --set-string image.tag=NEW_TAG`. Check each worker against its own mounted volume. UI jobs and independent workers must not both run the same pipeline.

The chart marks checkpoint claims with `helm.sh/resource-policy: keep`. First deploy the annotation with all existing claims present. A previous chart revision cannot protect a claim removed in that same upgrade. Retained claims can outlive the release and require manual management. Disabled persistence, deleted storage or an ephemeral volume cannot be recovered by an application update.

## Rollback

Stop the new processes. Before any new writes, restore the previous binary and the matching files from the manifest to their original locations, with their original access controls and external dependencies. Check the job list and run `defnex checkpoint inspect --path PATH` before resuming. If the new version has already replicated data, preserve its latest checkpoints and reconcile them with source and target progress before considering older cursors. Restoring a stale cursor can replay writes. An older binary may ignore new options or reject a new cursor format.
