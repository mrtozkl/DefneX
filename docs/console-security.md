# Console access and managed credentials

## Mandatory sign-in

Both local and network installations check credentials, [role assignments](permissions.md) and applicable resource scopes. A password alone grants no permissions. Set the policy before startup. `DEFNEX_AUTH_ENABLED=false` is rejected. The [local launch example](console.md#start-the-console) sets up one administrator. Version 0.1.0 predates the mandatory checks. Keep `--auth-enabled` on that binary and avoid exposing existing installations until upgraded.

Open the console address in a private browser window. You should see **Sign in** only. Choose **Local account**, **LDAP / Active Directory** or **Sign in with SSO** as configured. Check your identity in the sidebar. Select **Sign out** and use the browser Back button to check that access requires a new login. For a denied login ask the administrator to check the exact provider, username and group or scope assignment.

The server redirects anonymous requests for `/` to a separate `/login` document. The login form, password exchange, OIDC start and callback, and minimal health and readiness probes are public. Panel assets, session details, workspace APIs and console metrics require a valid session and permissions. Protected APIs return 401 for missing or revoked sessions and 403 for insufficient privileges. Revocation takes effect on the next request. Keep proxies from caching either the login response or panel content.

## Rollout

1. Take a verified backup of the management database. Stop older console processes and workers before migrating. Run `defnex metadata init` as the schema owner to upgrade versions 1 through 11 to version 12.
2. Use HTTPS at the ingress. Configure authentication and a private, randomly generated `DEFNEX_SESSION_SECRET` of at least 32 bytes. All replicas that serve the same console must use the same key, identity providers, roles, scope map and management database. [OIDC mode](enterprise-controls.md#oidc-sign-in-with-mandatory-mfa) currently uses one UI replica for the browser sign-in exchange.
3. Start the console with `defnex ui --auth-enabled`. All users must sign in again when upgrading from schema 6 or earlier. Test the allowlist, sign-in and permissions with one administrator and one restricted account before moving traffic.
4. Rotate the signing key if you restore a physical backup or change the identity provider. Update all replicas together. Keep administrative access to the deployment separate from the console in case a policy change locks out all users.

## Session revocation

Open **Active sessions** in the console sidebar. A global administrator or a principal with `session.manage` can inspect the latest 500 active sessions, revoke an individual session, or sign out every session for a specific provider and user. The latter action includes sessions outside the displayed list. Treat this permission as installation-wide administrative access.

1. Match the username, provider and start time. **This session** marks your own browser.
2. Choose **Revoke** for one session or **Revoke all for user** for the selected provider and username. Check the confirmation and choose **Revoke**.
3. Choose **Refresh** and check that the session is gone. Revocation applies on the next request. Revoking your own session reloads the console and requires a new sign-in.

| Request | Effect |
| --- | --- |
| `GET /api/auth/sessions` | Lists provider, username, session ID, creation and expiry times in Unix seconds. The response marks the current session ID. |
| `POST /api/auth/sessions/revoke` with `{"id":"<session ID>"}` | Revokes one session. |
| `POST /api/auth/sessions/revoke` with `{"provider":"ldap","username":"ada"}` | Revokes all matching sessions. OIDC uses the exact subject as the username. |
| `POST /api/auth/logout` | Invalidates the presented bearer token or cookie and clears the browser cookie. |

Each login generates a fresh random identifier inside a signed token. The [server-side session check](https://cheatsheetseries.owasp.org/cheatsheets/Session_Management_Cheat_Sheet.html) uses a digest of the token. Session IDs returned by the API cannot authenticate a request. Revocation blocks subsequent requests, including requests with a copied bearer token. Work already accepted and upstream IdP sessions can continue.

Managed installations share session membership and login counters through PostgreSQL. A database error blocks authenticated requests. Both tables are unlogged and may be empty after a crash or failover. The [logical backup](metadata-backup.md) excludes their data and restore clears both. For manual backups use the same [pg_dump exclusions](https://www.postgresql.org/docs/16/app-pgdump.html). File mode keeps these records only in memory and signs users out on restart. Expired entries are ignored immediately and cleaned during subsequent login activity.

## Login and network policies

The defaults apply to the console listener, including its metrics route. Keep worker metrics listeners behind separate infrastructure access controls. Health and readiness probes remain accessible.

| Setting | Default | Meaning |
| --- | --- | --- |
| `DEFNEX_LOGIN_LIMIT_IP` | 60 | Password submissions and OIDC sign-in starts per client address in 60 seconds |
| `DEFNEX_LOGIN_LIMIT_USER` | 10 | Password submissions per trimmed, lowercase username in 60 seconds, across addresses |
| `DEFNEX_UI_ALLOWED_NETWORKS` | Unset | When set, only listed IP addresses and CIDR ranges are allowed |
| `DEFNEX_UI_DENIED_NETWORKS` | Unset | Block listed IP addresses or CIDR ranges even when an allow rule matches |
| `DEFNEX_UI_TRUSTED_PROXIES` | Unset | Accept forwarded client addresses only through these known proxy hops |

These [login limits](https://cheatsheetseries.owasp.org/cheatsheets/Authentication_Cheat_Sheet.html) count successful and unsuccessful submissions. A fixed window starts with the first attempt. Excess requests receive HTTP 429 with a 60-second retry hint. Choose a larger IP allowance for many users behind an egress gateway. Protect the identity provider separately.

Supply comma-separated IPv4 or IPv6 addresses or CIDRs. Omit unused variables. For example, an ingress on a dedicated proxy subnet can use the following settings.

```sh
export DEFNEX_UI_ALLOWED_NETWORKS='192.0.2.0/24,2001:db8:100::/48'
export DEFNEX_UI_DENIED_NETWORKS='192.0.2.18'
export DEFNEX_UI_TRUSTED_PROXIES='10.42.8.0/28'
```

Configure the ingress to replace untrusted forwarding headers or append the actual client address. The console walks [X-Forwarded-For](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/X-Forwarded-For) from right to left until the first untrusted address. It ignores forwarding headers from other peers. Requests from trusted proxies without a usable client address, or with multiple header lines, are denied. Restrict direct connections to trusted infrastructure.

## Organization, project and pipeline scopes

`DEFNEX_UI_SCOPES` is an optional JSON policy managed by the deployment operator. It requires authentication. Leave it unset to retain the existing role model. When enabled, every user needs an explicit assignment. Provider names and identifiers are case-sensitive. A global assignment preserves the user's existing permissions. Scopes can only narrow those permissions. OIDC identities must also appear in `DEFNEX_UI_ROLES`.

```json
{
  "global": ["local:admin"],
  "pipelines": {
    "orders": {"organization":"north","project":"sales"},
    "returns": {"organization":"north","project":"sales"},
    "payroll": {"organization":"north","project":"hr"}
  },
  "subjects": {
    "ldap:director": [{"organization":"north"}],
    "ldap:analyst": [{"organization":"north","project":"sales"}],
    "oidc:91402": [{"organization":"north","project":"sales","pipeline":"orders"}]
  }
}
```

Assignments are cumulative. A pipeline grant requires a matching organization and project. A misspelled grant with no matching pipeline fails startup. New IDs remain hidden from scoped users until assigned. Treat pipeline IDs as permanent identities and never reuse them across teams. Restart all UI processes after policy changes.

Restricted users see only assigned jobs, their mapping names, referenced database names and engines, job status and worker records. History, checkpoint read/reset and start/stop are checked against both assignment and permissions. Global configuration, audit, catalog, exports, backups, synthetic data and session management are unavailable. With scopes enabled the UI's aggregate `/metrics` route requires a global authenticated principal. Update monitoring clients accordingly. Separate the management database, CLI credentials, worker endpoints and Kubernetes permissions independently. Console scopes apply to HTTP requests.

## External secrets for managed workspaces

Use complete references such as `password = "${external:ORDERS_PASSWORD}"` in the managed workspace. The trusted deployment supplies a JSON allowlist in `DEFNEX_SECRET_BINDINGS`. Only the aliases are saved in the workspace. This feature is available for managed job starts, catalog connections, reconciliation, managed DLQ access and workspace rollback checks. The standalone file backend retains its existing environment and mounted-file references.

```json
{
  "ORDERS_USER": {"provider":"vault","mount":"kv","path":"prod/orders","field":"username"},
  "ORDERS_PASSWORD": {"provider":"vault","mount":"kv","path":"prod/orders","field":"password"},
  "REPORTS_PASSWORD": {"provider":"aws","secret_id":"prod/reports","field":"password"}
}
```

For [Vault KV v2](https://developer.hashicorp.com/vault/api-docs/secret/kv/kv-v2), set `DEFNEX_VAULT_ADDR` to the HTTPS origin and `DEFNEX_VAULT_TOKEN_FILE` to an absolute file path. Use `DEFNEX_VAULT_CA_FILE` for a private CA in PEM format. Grant read access only to the required secret paths. A Vault agent can renew the token file. DefneX reads the current version through the mount's data endpoint.

For AWS Secrets Manager, run the [AWS Workload Credentials Provider](https://docs.aws.amazon.com/secretsmanager/latest/userguide/workload-credentials-provider.html) in the same network namespace. The local HTTP endpoint is fixed to 127.0.0.1 with port 2773 by default. Override the port with `DEFNEX_AWS_AGENT_PORT`. Provide the agent's request token file through `DEFNEX_AWS_AGENT_TOKEN_FILE` (default `/var/run/awssmatoken`). Grant the agent access only to the selected secrets. The client requests a refresh and reads `SecretString`. Supply `field` for a JSON property, or omit it for a plain string.

The resolver ignores system HTTP proxies, rejects redirects, and uses the same fetched object for fields within one resolution. Missing aliases, unreadable tokens and denied or invalid responses stop resolution. No local credential fallback occurs. Values are read again on the next job start or connection lookup. Managed PostgreSQL jobs can also poll for changes while running.

## Live PostgreSQL password rotation

Enable polling on the process running the job, including the UI for in-process jobs and each standby. Set `DEFNEX_PG_PASSWORD_REFRESH_SECONDS=60` or the Helm value `pgPasswordRefreshSeconds: 60`. The default is `0` (disabled). Enabled intervals range from 1 to 86400 seconds. Allow for one lookup per endpoint per interval, provider limits and additional connections during validation. A standby refreshes the configured passwords on takeover.

Use separate host, database, username and password fields in a managed workspace. The job pins its original settings and identity. Change the password behind an existing Vault, AWS, mounted-file or `secrets.env` reference. A running process cannot pick up a replacement environment variable from a new deployment. A role change is rejected. Updates to an entire PostgreSQL `connection_string`, TLS settings and standalone job credentials require a controlled restart.

1. Check that the job is healthy and the source retains enough WAL. Reserve an additional replication connection for validation. Verify the new password works on the same endpoint and role before retiring any previous credentials. Keep existing sessions open during the change.
2. Publish the new password. A rejected lookup, changed username or failed authentication leaves established connections in place and triggers another attempt after the polling interval. On the target, a validated client waits for the current write transaction to finish. The writer keeps its fencing epoch.
3. On the source, the worker authenticates a second replication session and checks its system identifier. PostgreSQL permits [one consumer per logical slot](https://www.postgresql.org/docs/16/logicaldecoding-explanation.html). After a completed batch, or while idle, the worker releases the old stream, discards uncommitted prefetch and resumes the same slot from the durable cursor. A consistent snapshot finishes before the password is checked for CDC. Readiness can briefly drop during handover.
4. Check `defnex_pg_password_refresh_total` with labels `pipeline_id`, `side` (`source` or `target`) and `result` (`success` or `failure`). Unchanged passwords do not increment the counters. Confirm that the existing run ID remains active and the checkpoint advances as changes arrive.
5. If the slot cannot reopen after release, the worker stops without creating a new slot or resetting the checkpoint. The handover timeout is 10 seconds. Check ownership, slot availability and credentials before restarting from the saved position. A forced disconnect of the old client before validation may also require a restart.

## Managed connector refresh

Set `DEFNEX_PASSWORD_REFRESH_SECONDS` to 1 through 86400. It takes precedence over the existing `DEFNEX_PG_PASSWORD_REFRESH_SECONDS` setting, including when set to zero. Both settings apply to managed workers, UI jobs and Kafka pools. Keep credential references stable. Use a provider or replace the mounted secrets file atomically.

SQL Server, Oracle and Couchbase refresh passwords. Kafka refreshes the SASL password. MongoDB accepts password changes inside the same authenticated URI. S3 accepts a replacement key pair and Iceberg also accepts a new Polaris client secret. Retain the same account, endpoint, database, TLS settings and URI options. Use storage credentials for the same principal and scope. A changed access key ID cannot itself prove the principal.

Source CDC readers reopen from the durable checkpoint. Streaming refresh waits until the initial snapshot finishes. A target replacement waits for an active batch to finish. Lookup failures retain the previous binding. Some drivers authenticate lazily and a bad replacement can stop the worker on its next use. Check `defnex_password_refresh_total`, readiness and checkpoint progress together. Verify replacement credentials on a test connection before revoking the old credentials. When catalog checks are enabled, the job also resolves both connections before catalog reads.

For management PostgreSQL choose one of `DEFNEX_METADATA_PASSWORD` and `DEFNEX_METADATA_PASSWORD_FILE`. A file should be a private single UTF-8 line, at most 64 KiB. The optional terminal newline is stripped. New database connections and backup tools re-read it. Replace it atomically when changing the database password. Authenticated sessions retain their locks. Apply the same convention to `DEFNEX_RECOVERY_PASSWORD_FILE` for an isolated restore.

## Helm

Use `controlPlane.auth.scopesSecret` and `controlPlane.auth.sessionSecret` for UI-only Secrets containing `DEFNEX_UI_SCOPES` and `DEFNEX_SESSION_SECRET` respectively. Configure `loginLimitIp`, `loginLimitUser`, `allowedNetworks`, `deniedNetworks` and `trustedProxies` under `controlPlane.auth`. Network values are YAML lists.

For external credentials, configure `controlPlane.credentialSecret` and an independent `workspace.jobs[].credentialSecret` per worker. Only provision the aliases and tokens that each pod needs. The chart mounts the corresponding Secret read-only at `/etc/defnex/providers` and injects its `DEFNEX_SECRET_BINDINGS` key. Use the file keys `vault-token` and `aws-agent-token` as appropriate. Optional environment keys are `DEFNEX_VAULT_ADDR`, `DEFNEX_VAULT_CA_FILE` and `DEFNEX_AWS_AGENT_PORT`. For a custom CA include `ca.crt` and set the CA path to `/etc/defnex/providers/ca.crt`. Deploy external agents separately. Roll pods after changing environment-backed settings.
