# Transaction boundaries, verification and access

All four controls are opt-in. Use an isolated staging environment with the same database versions, connector settings and identity provider as production before enabling them. Change worker settings with the job stopped and keep all workers on the same version.

## Find delivery controls in the console

Open **Pipelines â†’ Edit pipeline â†’ Replication settings** on a stopped job. Select the source, target and start mode first. These choices determine which controls are available. Check the linked prerequisites before enabling each option.

| Control in the editor | Use it for |
| --- | --- |
| **Keep source transactions together** | [Relational transactions](#relational-transactions) across supported engines |
| **Commit receipts with data** | [Native receipts](#native-destination-receipts) on supported destinations for PostgreSQL CDC |
| **Block automatic retries after ambiguous CDC writes** | [Managed delivery review](#guard-cdc-deliveries) after an uncertain write |
| **Verify both catalogs before each CDC batch** | [Schema checks](#guard-schema-changes) for fixed relational tables |
| **Fence stale workers** | [Write fencing](#fence-worker-writes) during a takeover |

Choose **Apply changes â†’ Validate â†’ Save changes**. Test a known change and inspect the checkpoint. **Schema changes â†’ Compare** reviews table definitions on demand. Use the CLI procedures below for content reconciliation and resolution of uncertain deliveries.

## Relational transactions

Set `preserve_transactions = true` under `[engine]` or `[jobs.engine]`. The UI calls this **Keep source transactions together**. Each side can be PostgreSQL, SQL Server or Oracle. The setting applies to CDC. Initial copies retain snapshot batch boundaries. Disable the DLQ, provision the destination schema and verify the mapped primary keys. Each source commit is applied in one destination transaction. The destination writer may combine operations by key. Triggers and intermediate row order can differ from source statement execution.

- **PostgreSQL** requires pgoutput. Only PostgreSQL to PostgreSQL supports [encrypted spill and transaction receipts](transaction-recovery.md).
- **SQL Server** reads the selected capture instances through a shared high LSN and groups records by [commit LSN](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/cdc-fn-cdc-get-all-changes-capture-instance-transact-sql). Use one instance per table with a captured unique key and both images of updates. An incomplete update, a key change or a checkpoint inside a returned commit stops the job.
- **Oracle** buffers by [LogMiner XID](https://docs.oracle.com/en/database/oracle/oracle-database/19/refrn/V-LOGMNR_CONTENTS.html), drops rolled-back transactions and orders commits by SCN, redo record and statement number. Enable supplemental logging and allow reading primary key metadata. Retain redo from the oldest active transaction. Start at a confirmed transaction boundary. Switching between row and transaction checkpoints requires a reconciled fresh snapshot. The parser handles the supported SQL redo subset only.

For SQL Server and Oracle, `max_batch_bytes` rejects oversize decoded commits before delivery. The polling window and open Oracle transactions also occupy memory. Size the worker for both. A crash between the destination commit and saving progress can replay the transaction. Use idempotent writes and test failures involving triggers, foreign keys and interrupted commits against each vendor database.

## Compare mapped content

Pause source writes, drain CDC and stop the managed PostgreSQL to PostgreSQL job. Reserve a maintenance window. Run the following with the management database environment configured.

```sh
defnex metadata reconcile --job orders --secrets secrets.env --content
```

This option takes a managed job lock and PostgreSQL `SHARE` locks on **all mapped source and target tables** before reading. Writers wait until comparison finishes. Use accounts authorized to acquire those locks. Lock requests time out after five seconds and each statement has a 30-second limit. The default command without `--content` retains the lighter [count and key checks](metadata-operations.md#compare-postgresql-tables).

The command requires UTF8, ordinary tables with explicit one-to-one mappings, complete primary keys and unfiltered publications for pgoutput. It rejects RLS, inheritance and unsupported projections. Key columns can combine integers, text, varchar and UUID. Other supported fields include boolean, bytea, date, time, timetz, timestamp, timestamptz, interval, numeric, JSONB, inet, cidr and macaddr. Comparison uses PostgreSQL text output with UTC and ISO formatting. Decimal scale differences can therefore show up as changed values. Generated columns and target-only columns are outside the comparison. Source column renames and exclusions follow the relational mapper. All mask modes are supported on non-key text and varchar columns. Other supported non-key types allow a null mask.

Two sorted cursors fetch up to 256 records per side. Each table reports `missing` (source only), `extra` (target only), and `changed` (same key, different mapped content). The report excludes key values and row data. Differences cause a nonzero exit. There is no repair step.

For jobs using receipts, `receipt_matches_checkpoint` compares the target slot and commit LSN with the managed checkpoint. A missing or different receipt fails the comparison. Without receipts the field is null. The locks stabilize the current tables. They cannot reconstruct a historical source snapshot at a specific WAL position or prove the absence of earlier unreplicated writes.

## Online PostgreSQL comparison

```sh
defnex metadata reconcile --job orders --online
defnex metadata reconcile --job orders --online --source-snapshot "$SOURCE_ID" \
  --target-snapshot "$TARGET_ID" --at-lsn "$SOURCE_COMMIT_LSN"
```

The first command opens independent repeatable-read, read-only transactions without acquiring the worker lock or blocking ordinary writes. It reports both database snapshots and the checkpoints observed before and after the scan. A difference can reflect replication lag. Treat the result as provisional and repeat it before acting. Large scans retain old row versions. Monitor query duration and vacuum progress.

The second command requires PostgreSQL target transaction receipts. An operator coordinates the source snapshot with the source commit LSN. Export each required snapshot inside its database with `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` followed by `SELECT pg_export_snapshot()`. Keep each exporting transaction open through snapshot import, then roll it back. Read the target's `commit_lsn` for the pipeline in the exporting transaction. Omit `--target-snapshot` only if the live destination still has the requested receipt. A different target slot or LSN fails the check. The server cannot independently infer a source commit LSN from a snapshot ID, so the report marks `source_anchor_verified` false. An expired source snapshot cannot be recreated from a bare LSN. Both commands only report differences.

### Verify a recent source snapshot

Add `--verify-source-anchor` to the historical command to require source WAL evidence. Use a PostgreSQL primary where an administrator has installed `pg_walinspect` in a trusted `defnex_control` schema and authorized this inspection. WAL inspection provides access to sensitive material. Use a dedicated administrative comparison role with appropriate access. The worker needs no additional rights. The command never installs extensions or changes grants.

Export the source snapshot immediately after the relevant transaction commits. Preserve its exporting session. Capture the target snapshot once the corresponding transaction receipt appears. The two databases can continue processing changes during comparison.

The strict check requires a retained ordinary commit at the requested LSN, a snapshot with no concurrent transactions, the next expected transaction ID and no later visible commit. The scan is bounded to 16 MiB of WAL. Missing history, prepared commits, an ambiguous transaction boundary, permission failures or a different target receipt stop the comparison. On a busy system even an unrelated transaction can prevent verification. Only a successful strict check reports `"source_anchor_verified": true`. Independent snapshots and the operator-coordinated comparison remain available without WAL access.

## Native destination receipts

For a managed PostgreSQL pgoutput source, MongoDB replica sets, SQL Server and Oracle can recover the commit-to-checkpoint gap automatically. This is opt-in. Start with a dedicated pipeline ID, stable source slot and empty checkpoint. Keep a single writer for a given destination keyspace.

```toml
[jobs.engine]
snapshot_mode = "cdc_only"
target_fencing = true
target_receipts = true
batch_size = 1

[jobs.target_options]
auto_create_target = false
```

Create all application tables or collections first. Apply [the SQL Server DDL](../deployment/mssql/delivery-receipts.sql) or [the Oracle DDL](../deployment/oracle/delivery-receipts.sql) on the destination. In MongoDB reserve the collection `defnex_delivery_receipts` in the configured application database. The writer uses it for ownership and requests majority transaction commits. Keep all mapped MongoDB collections in that database. Use a replica set or cluster with transaction support. Protect the receipt store from unrelated writes and restore it together with the business data.

Use fixed, keyed mappings, disable schema evolution, DLQ, spooling, `delivery_guard` and the separate PostgreSQL `transaction_receipts` option. MongoDB requires one source event per batch. SQL Server and Oracle also support `preserve_transactions = true` to apply each complete source transaction as one batch, including changes to multiple tables. This fixes delivery boundaries across restarts.

A worker must acquire a strictly newer ownership epoch. Each write checks that epoch and advances a single receipt in the destination transaction. On restart, only the current checkpoint or one subsequent batch is accepted. An identical replay of the saved batch skips the writes and advances the checkpoint. A different operation, destination, key, value or source position at that sequence stops the job. A lost epoch prevents later transactions from committing. SQL writers lock the receipt row, so an earlier transaction can finish before a newer claim takes effect. Restore the original mapping and investigate any mismatch before resuming. Never delete receipts to bypass this check.

## Guard CDC deliveries

Upgrade management PostgreSQL to schema 12 first. Use these options in the managed job configuration. Each option defaults to false.

```toml
[jobs.engine]
snapshot_mode = "cdc_only"
delivery_guard = true
target_fencing = true
catalog_guard = false

[jobs.target_options]
auto_create_target = false
```

With `delivery_guard`, a worker records a proposed checkpoint before sending each batch. It checks management ownership again before writing, disables engine retries, commits the checkpoint and removes the pending record together, then acknowledges the source. A crash or error leaves a durable block on restart, standby takeover and checkpoint reset, including when a later configuration disables the guard. Use pre-created targets, fixed mappings and no schema evolution, DLQ, transaction spooling or native receipts. Each pipeline needs its own stable ID. Stop all older binaries before rollout.

For Couchbase, S3, Iceberg and Kafka, fencing uses this guarded handover. SQL Server, Oracle and MongoDB can also select this manual mode when native receipts are disabled. A request already submitted can still complete during a network partition. The next worker cannot begin delivery until the outstanding batch is reconciled. This mechanism cannot revoke an in-flight request, control driver retries, atomically roll back partial writes across destinations or protect against independent writers. Use destination-specific idempotency or deduplication when required. PostgreSQL additionally supports [transactional epochs](#fence-worker-writes) and [native transaction receipts](transaction-recovery.md).

```sh
defnex metadata delivery --job orders
defnex metadata delivery --job orders --resolve "$ID" --outcome applied --confirm-isolated
```

First isolate the old worker and its connections, then inspect all effects between the last checkpoint and the proposed position. Use `applied` only after verifying the entire batch. Use `retry` only after confirming zero remaining effects. Reconcile partial effects before choosing either outcome. Both decisions require the current delivery ID and are audited. A retry releases the block without moving the checkpoint. An applied decision advances it. Restart the worker after resolution.

### Recover a partial destination write

Enable `delivery_guard` before a managed CDC run to keep an unresolved delivery blocked across restarts. A checkpoint error stops the worker. Without a durable guard, inspect the destination before a manual restart. Record the batch identity, keys and source positions with the decision. HTTP 202 from S3 or Polaris leaves the write unconfirmed and stops checkpoint advancement.

| Target | Failure handling | Evidence to check before resuming |
| --- | --- | --- |
| Kafka | The producer resolves the batch topics before sending and disables automatic error backoff. A failed send may already have appended a record. | Compare keys, source positions and records in each partition. A matching key alone does not prove deduplication. |
| Couchbase | Previously submitted writes can complete after a failure. The writer waits for them and stops on a partial or uncertain result. | Inspect every affected document, including earlier operations on the same key. |
| S3 | A create-only PUT uses `If-None-Match: *`. On HTTP 412, a full GET must match both length and SHA-256. A different payload stops delivery. HTTP 409 is transient. | Reserve the prefix for this pipeline, grant read access and verify that the service enforces conditional writes. Check every object produced by the batch. |
| Iceberg | A lost snapshot commit response or a failure after committing an earlier table stops delivery. | Check each table's snapshot history, manifests and data files in the catalog. Tables commit independently. |

The local Kafka, Couchbase and S3-compatible tests exercise live services. The Iceberg tests include simulated error responses and a [live Polaris drill](clean-install.md#verify-retention-and-catalog-recovery) with a failure on the second table. On an empty table, DefneX treats the Polaris value -1 as an absent snapshot and requires the main reference to remain absent for the first commit. Rehearse recovery against your catalog and storage policies before enabling automatic restarts.

## Guard schema changes

Set `catalog_guard = true` for managed CDC between pre-provisioned PostgreSQL, SQL Server or Oracle tables with explicit namespaces and no schema evolution. This can be enabled independently of the delivery guard. First start records both catalogs. Matching revisions reuse that contract. A different catalog stops the worker before delivery. The check reads the mapped columns and primary key order at startup and before every batch. PostgreSQL includes defaults, generation, collation, constraints, index and trigger definitions. SQL Server and Oracle include connector-specific type and nullability information. Budget for catalog connections on both databases. Checks see changes visible to the database user at read time. Concurrent DDL can still race the write. The worker never applies DDL automatically.

```sh
defnex metadata catalog-review --job orders
defnex metadata catalog-review --job orders --approve "$DIGEST"
```

Compare the baseline and current catalog while the worker is stopped. Check data compatibility and migrations before approving. Approval checks the job, workspace version and both catalogs again, then records an audit event. An unresolved delivery blocks approval. The separate PostgreSQL transaction receipt schema check still applies.

## Fence worker writes

Use one management database and one unique pipeline ID per protected target. Stop all older workers before rollout. Install [worker-epochs.sql](../deployment/postgres/worker-epochs.sql) in the **target** PostgreSQL database as its owner. For a dedicated worker role, grant the following access in addition to data-table permissions.

```sql
GRANT USAGE ON SCHEMA defnex_control TO replicator_writer;
GRANT SELECT, INSERT, UPDATE ON defnex_control.worker_epochs TO replicator_writer;
```

Set `target_fencing = true` under `[engine]` or `[jobs.engine]`. Disable automatic table creation, schema evolution and the DLQ. The UI disables table creation when saving a fenced job. Local checkpoint files cannot issue fencing tokens.

A worker first claims its management run ID on the destination. The ID must be strictly newer. Before committing data, the worker rechecks management ownership and locks the matching epoch row in the same target transaction. Once a successor claims a higher epoch, the previous writer cannot commit. A writer already holding the epoch lock can finish before the new claim. A blocked claim times out in ten seconds. Use receipts separately for duplicate protection. Only writers running with fencing enabled participate.

After a management restore, verify that the next run ID exceeds the stored target epoch. Keep workers stopped if the sequence has moved backwards. Reconcile both databases and recover the management sequence under change control. Never delete the epoch to force a restart.

## OIDC sign-in with mandatory MFA

Expose the UI only through HTTPS. Register one confidential OpenID Connect client using the authorization code flow, [PKCE S256](https://www.rfc-editor.org/rfc/rfc7636.html), `client_secret_basic`, RS256 and the exact callback URL. Require MFA at the provider. The [ID token](https://openid.net/specs/openid-connect-core-1_0.html) must contain the [`mfa` authentication method](https://www.rfc-editor.org/rfc/rfc8176.html) in `amr`, one audience matching the client, a unique signing key ID and the requested nonce. Providers that report MFA only via `acr` require a different configuration at the provider.

Supply these five values to the UI through a private secret. Run `defnex ui --auth-enabled`.

| Variable | Required value |
| --- | --- |
| `DEFNEX_OIDC_ISSUER` | Exact HTTPS issuer with OpenID discovery |
| `DEFNEX_OIDC_CLIENT_ID` | Registered client ID |
| `DEFNEX_OIDC_CLIENT_SECRET` | Confidential client secret |
| `DEFNEX_OIDC_REDIRECT_URI` | For example `https://console.example.org/api/auth/oidc/callback` |
| `DEFNEX_UI_ROLES` | JSON using exact case-sensitive subject identifiers, e.g. `{"oidc:123456":"operator","oidc:789012":"admin"}` |

For Helm, use `controlPlane.auth.enabled=true`, `controlPlane.auth.oidcSecret=<dedicated-secret-name>` and one UI replica. The chart injects only these keys into the UI container. Keep the secret separate from worker and workspace credentials. Set a fresh session key when changing issuer or rolling back login policy. A configured `DEFNEX_SESSION_SECRET` must contain at least 32 bytes. Omitting it generates a new key on each restart.

For a private issuer, set `DEFNEX_OIDC_CA_FILE` to a PEM trust bundle or set `controlPlane.auth.oidcCaSecret` to a Secret containing `ca.crt`. This replaces public roots for the OIDC client only. Include the issuing roots for all discovery, token and signing key endpoints. Restart the UI after trust changes. Verify the provider and sign in with a mapped account before granting ingress.

The UI verifies discovery at startup and retrieves signing keys from the discovered HTTPS JWKS endpoint during login. Discovery and endpoint URLs must have no query, fragment or embedded credentials. Configure the ingress to omit callback query parameters from access logs. Single-use sign-in state is bound to the browser by a secure cookie, held in memory for five minutes and limited to 1,024 outstanding requests. Restarting the UI clears pending logins.

In OIDC mode local and LDAP logins and earlier password sessions are rejected. Only explicitly assigned subjects can sign in. Sessions expire after at most 15 minutes or at ID token expiry, whichever comes first. Sign-out revokes the console session and clears the cookie. [Administrators can also revoke active sessions](console-security.md#session-revocation). The provider session may remain active. MFA enrollment and challenges are handled by the identity provider.

## Central masking and dual approval

### Review a mapping

Open **Pipelines → Edit pipeline → Data lineage**. Follow the saved job to each downstream destination. The view matches exact connection IDs, namespaces and table names. It includes disabled jobs in the visible workspace. Aliases, implicit default schemas, dynamic table selection and external consumers can hide additional paths. Review any return path before starting workers.

Under **Column mapping**, choose **Sensitive candidates** or **Candidates without a mask**. The filters use field names such as email, phone, IBAN, TCKN and account number, including renamed fields. They inspect no row values. Review false positives and missed fields with the data owner. Select a strategy for each field or use **Bulk mask**, then apply and save.

### Require masking

Stop writers and take a backup before upgrading management PostgreSQL to schema 12. The database owner can set the installation policy using a SQL editor. Both controls are opt-in. Keep policy write access away from console operators. The example assumes separate authorized accounts and explicit mappings for every job.

```sql
UPDATE defnex.governance_policy
SET required_masks = ARRAY['email'], dual_approval = true
WHERE singleton;
```

Managed workspace saves, rollbacks and new managed runs validate the policy. The check covers explicit mapped field names and their renamed destinations, ignoring ASCII case. Exclude unneeded fields with **Only copy listed columns** and a nonempty list. Otherwise include a mask for each required name that could pass through. Use one **Redact**, **Set null** or **SHA-256** rule per protected target. Keys and unfiltered overflow columns cannot carry protected data. Use explicit paths for nested fields. This validation cannot discover arbitrary fields inside opaque payloads. Test the actual destination before resuming jobs. Restart running jobs after a policy change. File-only workers do not consult the database policy.

### Approve a restore or checkpoint reset

1. Sign in with workspace save or checkpoint reset permission for the action. Stop affected jobs. From **Versions** choose **Restore** on the intended revision, or open the pipeline details and choose **Reset checkpoint**. Confirm. A pending request leaves the original state intact.
2. Within ten minutes, a different authorized account opens the same action on the same resource. Check the requested version or checkpoint and the requester's identity before choosing **Approve**. Approval applies the change immediately. Use individual identities and avoid shared accounts.
3. Verify the new workspace version or empty checkpoint, then review the audit log. After expiry or a state change recheck the resource and request a fresh review.

The first API call returns HTTP 202 with a pending request ID. A second account repeats the request with `X-DefneX-Approval` and that ID. The server checks permissions again and consumes the matching request in the write transaction. A CLI rollback cannot approve a pending review. Logical recovery clears pending requests. Clear them explicitly during an isolated physical recovery before allowing access. This policy covers managed version rollback and checkpoint reset. Ordinary edits, operator SQL and file-mode operations remain separate privileges.
