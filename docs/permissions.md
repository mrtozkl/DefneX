# Console roles, LDAP groups and audit

See [session revocation, login limits, network access, team isolation and managed secret providers](console-security.md) for console access. Users upgrading from schema 6 or earlier must sign in again.

[Protected audit forwarding](siem.md) adds a PostgreSQL queue, signed HTTPS delivery and Prometheus alerts for console, CLI and worker events. Enable capture explicitly after configuring the collector.

For managed PostgreSQL jobs, see [live source and target password rotation](console-security.md#live-postgresql-password-rotation). Polling is disabled by default.

For [OIDC single sign-on with mandatory provider MFA](enterprise-controls.md#oidc-sign-in-with-mandatory-mfa), configure the issuer, confidential client, callback and explicit subject roles. OIDC mode disables password and LDAP logins.

For password authentication, launch `defnex ui --auth-enabled` with local credentials (`DEFNEX_UI_USER` / `DEFNEX_UI_PASSWORD`) and/or LDAP (`DEFNEX_LDAP_URL`, `DEFNEX_LDAP_BIND_DN_TEMPLATE`). The sidebar shows the current user, provider and sign-out control.

![Sign-in screen for the DefneX console](ui-login.png)

## Console roles and audit

Set `DEFNEX_UI_ROLES` to a JSON object keyed by the exact provider and login name. For example, `{"local:admin":"admin","ldap:deniz":"operator","ldap:ada":"viewer"}`. Restart the UI after changing assignments. In password mode only the configured local login and identities authenticated by the configured directory can sign in.

| Role | Access |
| --- | --- |
| viewer | Read pipeline status, connection names and engines, mapping names, metrics and checkpoints |
| operator | Viewer permissions plus start and stop |
| admin | Operator permissions plus configuration, validation, synthetic data generation, checkpoint reset, Kubernetes export and audit review |

The configured local account remains an administrator by default. **LDAP users default to viewer when group mapping is unset.** Assign any LDAP operators and administrators before rolling out the upgrade. In file mode, disabling authentication retains anonymous administrator access for local use except for the audit viewer. The managed console requires authentication. Role mappings require authentication. With no `DEFNEX_SESSION_SECRET`, the UI generates a temporary key at startup, so restarting requires signing in again. A stable private key and PostgreSQL session registry allow sessions to survive a UI restart. File mode clears its sessions on restart.

[Operator view](ui-operator.png)

## LDAP group permissions

Enable authentication and set `DEFNEX_LDAP_GROUP_PERMISSIONS` to a JSON object. Each key is a full group DN. Values are lists of roles, individual permissions or both. For example, in PowerShell:

```powershell
$env:DEFNEX_LDAP_URL = 'ldaps://directory.corp.local:636'
$env:DEFNEX_LDAP_BIND_DN_TEMPLATE = 'uid={username},ou=People,dc=corp,dc=local'
$env:DEFNEX_LDAP_GROUP_PERMISSIONS = @'
{
  "CN=Monitoring,OU=Groups,DC=corp,DC=local": ["viewer"],
  "CN=Auditors,OU=Groups,DC=corp,DC=local": ["audit.read"],
  "CN=OnCall,OU=Groups,DC=corp,DC=local": ["job.stop", "checkpoint.read"],
  "CN=QA,OU=Groups,DC=corp,DC=local": ["catalog.read", "synthetic.generate"],
  "CN=Platform,OU=Groups,DC=corp,DC=local": ["admin"]
}
'@
defnex ui --auth-enabled
```

For Helm, set `controlPlane.auth.enabled`, `ldapUrl` and `ldapBindDnTemplate` under `controlPlane.auth`. Put the same mapping in `controlPlane.auth.ldapGroupPermissions` as a YAML map. An empty Helm map leaves the environment variable unset. The server rejects an explicitly empty JSON map, empty grant lists and unknown permissions at startup.

After a successful bind the console reads `memberOf` directly from the bound user's entry. The template must produce the user's full DN, e.g. `CN={username},OU=People,DC=corp,DC=local` when the login is the CN. UPN-only binds and recursive group expansion are unsupported in group mode. Allow users to read their own directory-managed memberships. Copy the DNs as returned by the directory. Matching ignores ASCII case and surrounding whitespace and compares the entire DN.

**Group mode replaces all LDAP user assignments in `DEFNEX_UI_ROLES`.** Local roles are unchanged. The server unions all matching grants. No match or missing memberships deny login, and a failed directory lookup grants no access. A user in Monitoring and OnCall can inspect checkpoints and stop pipelines. Starting pipelines requires a separate grant. Group sessions expire after 15 minutes at most. Directory membership changes take effect on the next login. Restart the UI after changing the mapping. The new configuration invalidates old group sessions even with a persistent session key.

Every matched user gets `console.read`. The API enforces the following permissions across the workspace. `GET /api/auth/session` lists the effective permissions and reports `custom` for combinations outside the three standard roles. The session response omits group names. Audit reviewers can see the groups that granted each checked permission.

| Permission | Access |
| --- | --- |
| `console.read` | View status, connection names and engines, jobs and mapping names |
| `session.manage` | List and revoke console sessions across the installation. Requires unrestricted authenticated access |
| `audit.read` | Review live and archived console events and worker logs. Inspect the retention policy and storage usage. Requires authentication |
| `retention.manage` | Preview or save retention settings, archive one batch and export to configured object storage. Include `audit.read` for access to the Log retention page |
| `retention.purge` | Preview, configure and run permanent cleanup of verified PostgreSQL archive copies |
| `retention.hold` | Place and release holds that exempt records from PostgreSQL cleanup |
| `backup.read` | View logical backup jobs, agent availability, WAL archival and replica status |
| `backup.manage` | Request a new logical backup or verify a recorded backup |
| `backup.restore` | Restore a recorded backup into the agent's configured empty recovery database |
| `checkpoint.read`, `checkpoint.reset` | Inspect or reset a pipeline checkpoint independently |
| `job.start`, `job.stop` | Start or stop a pipeline independently |
| `workspace.validate` | Read masked configuration and validate a workspace |
| `workspace.save` | Read masked configuration, file paths and secret names, edit all connections and pipelines, and save |
| `catalog.read` | Browse saved connection metadata |
| `deployment.export` | Export Kubernetes manifests **including credentials** |
| `synthetic.generate`, `synthetic.start` | Generate synchronously or start a background job, respectively |
| `synthetic.write` | Additionally allow a generation request to write to an output schema |
| `synthetic.read`, `synthetic.control` | List and download all background results or control jobs, respectively. Grant both to manage jobs in the drawer |
| `synthetic.provider.read`, `synthetic.provider.add`, `synthetic.provider.test` | List and use saved LLM profiles, save new profiles or test endpoints, respectively |

Only grant workspace editing, deployment export and external endpoint access to trusted groups. Health, readiness and Prometheus endpoints remain public for probes and scraping. Group policies apply to the web console and its API. Standalone CLI operations and worker processes are outside this policy.

## Operation audit

Open **Operations → Audit log** as an authenticated administrator or an LDAP user with `audit.read`. Search for a user, resource, permission, group or changed field and select an action and outcome. Select an action in the table to review the exact UTC time, permission checks and changes. The table uses local time. **Refresh log** reloads the latest events. The viewer and `GET /api/audit` show up to 500 events newest first within 2 MiB. In file mode this view covers the current process. With management PostgreSQL it spans console restarts and instances. Reading the log is itself audited and appears on the next refresh. Anonymous mode cannot read the log.

The UI server records sign-in attempts, session checks, sign-out, API reads, catalog lookups, validation, exports, configuration and worker actions, synthetic jobs, LLM profile operations and access denials. This includes automatic status refreshes and requests to the UI's metrics endpoint. A successful read means the API returned a response. The server cannot tell whether a person inspected that data. A successful background job or worker start records acceptance. Check the worker or job for its eventual result. Scheduled archive jobs, retention policy changes and CLI exports and verifications have separate PostgreSQL audit entries. Health checks, the static UI shell, other standalone CLI commands and the independent metrics server are outside this log.

Each `defnex.audit` JSON line includes UTC time and epoch milliseconds, actor, provider, role, action, HTTP method, registered route, target, permission checks, HTTP status and outcome. Each check lists only the matching LDAP groups that grant that permission. Failed logins keep the submitted name in `target.attempted_user` separately from verified identities. Workspace reads identify returned connections and pipelines and the level of detail. Successful saves list created, deleted and updated objects, including changed field names such as `engine.batch_size` or `password`. Arrays such as `mappings` are reported as a single field. The journal omits field values, credentials, raw request and response bodies, query strings and failure messages. Treat identifiers and group names as sensitive. Users with older LDAP group sessions must sign in again so that the server can identify which groups granted access.

By default, look for `defnex.audit` in stderr. To keep a local journal, set `DEFNEX_AUDIT_PATH` to a dedicated file in an existing writable directory, separate from workspace, secret and checkpoint files. Use one file per process. `DEFNEX_AUDIT_MAX_BYTES` defaults to 10485760. One previous file with suffix `.1` is retained. Forward logs for longer retention. Startup fails if the file cannot be opened. Runtime write errors fall back to stderr. To inspect recent entries on Windows use `Get-Content $env:DEFNEX_AUDIT_PATH -Tail 20 | ConvertFrom-Json`.
