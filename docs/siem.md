# Protected audit forwarding

DefneX can forward a single ordered stream of management events to an HTTPS collector. The collector must implement the [receiver contract](#receiver-contract) or translate it into your SIEM's native format. Forwarding is off by default. The console, CLI and workers never need the collector signing key.

## Rollout

1. Verify a backup of the management database, stop older binaries and run `defnex metadata init` as the schema owner. Version 8 adds the audit triggers, delivery state and pending queue. Leave the exporter disconnected from a recovery environment.
2. Prepare the HTTPS receiver and a dedicated sender process. Use separate access controls for the collector and its retained event history. Provide the existing `DEFNEX_METADATA_*` settings to the sender.
3. Set the URL and mount an independently generated random 32-byte key as 64 hexadecimal characters. Share that key only with the receiver. Use absolute file paths. The CA and bearer token are optional. The URL must have no embedded credentials, query or fragment. The HTTP client rejects redirects and bypasses system HTTP proxies.
4. Enable capture only when the receiver, data classification and capacity plan are ready. Enabling stores a fingerprint of the normalized URL and queues the enable event. It does not contact the receiver. Starting the sender will transmit queued data. Changing the registered destination requires an operator-reviewed migration.

```sh
export DEFNEX_SIEM_URL=https://collector.example.org/defnex/events
export DEFNEX_SIEM_HMAC_KEY_FILE=/etc/defnex/siem/hmac-key
# Set these only when required by the receiver.
export DEFNEX_SIEM_TOKEN_FILE=/etc/defnex/siem/token
export DEFNEX_SIEM_CA_FILE=/etc/defnex/siem/ca.crt

defnex metadata siem enable
defnex metadata siem verify
defnex metadata siem status
defnex metadata siem send --limit 10
defnex metadata siem serve
```

Only `send` and `serve` need key files. A manual send accepts 1 to 1,000 events and defaults to 100. Continuous service reloads settings between groups of 100, checks an idle queue every five seconds and backs off from 2 to 60 seconds on failure. Coordinate key changes with the receiver so it can accept both signatures during rollout. One sender holds a [PostgreSQL session lock](https://www.postgresql.org/docs/16/explicit-locking.html#ADVISORY-LOCKS) for each group. Use a direct database connection or session pooling.

## What enters the stream

- New console audit events and maintenance journal entries enter the outbox in the same transaction as the audit insert. Existing history remains in the original retention system.
- After capture is enabled, managed worker state changes, stop requests, first batch failures and first DLQ activity generate events in the same transaction as the run update. Repeated heartbeats do not generate events. Takeovers include the predecessor ID. A lost session is recorded as interrupted when the stored run state is updated.
- After capture is enabled, managed CLI operations record a success or failure on completion. The event contains canonical command names and an optional bounded job ID. Covered commands include `run`, `dlq`, `synthetic`, `export-k8s` and metadata commands. Offline tools, backup verification and restore are excluded. SIEM enable and pause have their own transactional records. Inspecting or delivering the queue never recursively enqueues an event.
- CLI and worker identity is the PostgreSQL session login. A shared service role cannot identify the individual at the terminal. Console records retain the authenticated user. Audit payloads may include usernames, groups, job and resource identifiers. Keep them within the approved trust boundary.

CLI completion logging is best effort and emits a warning on database failure. A process killed before completion can lack this event. The console retains its local audit fallback. The sender only sees events committed in PostgreSQL. Local fallback records require separate reconciliation.

## Receiver contract

Expect one UTF-8 JSON POST per event. The envelope has `type=defnex.siem.v1`, `stream_id` (UUID), `sequence` (positive integer), `previous_sha256`, `sha256` and a nested `event` object. The event is the final member and its exact original JSON bytes are preserved.

1. Verify `X-Defnex-Signature` using a constant-time comparison with `sha256=` followed by lowercase hexadecimal HMAC-SHA-256 of the **exact request bytes**. Decode the key file from hex first. Validate the optional bearer credential separately.
2. Deduplicate by `Idempotency-Key`, formatted as the stream UUID, a colon and the decimal sequence. A repeated ID with the same hash must be safe to accept. Reject a divergent hash or a gap and alert the operator. A sender crash or lost response can cause repeated delivery.
3. Check the prior digest against an independent receipt. The first event uses 32 zero bytes. Compute [SHA-256](https://www.postgresql.org/docs/16/functions-binarystring.html) over the previous 32 raw digest bytes, the sequence as eight big-endian bytes and the exact original UTF-8 event bytes, in that order. Reformatting the JSON changes the digest. The [loopback integration test](../scripts/check-siem.py) implements these checks.
4. Persist the event and receipt before returning any HTTP 2xx status. On a timeout, redirect or other status, the sender leaves the event pending and stops the group. Each accepted event advances the database cursor and removes its pending copy atomically. Live and archived audit history follow the existing retention policy.

## Operations and recovery

`defnex metadata siem pause` stops new sends after the in-flight request and continues capturing events. Resume with `enable` and the original URL. Pending records have no time-based deletion. Monitor disk use during outages. Events exceeding 8 MiB stop delivery at that sequence. Investigate the event with an authorized operator before resuming.

`status` reports the stream, issued and delivered counts, head and acknowledged digests, the oldest pending time and last successful delivery. `verify` scans the pending chain in one database snapshot. It does not verify the receiver or deleted history. Compare the acknowledged digest with independently retained receipts. Keep the receiver's records and signing keys outside the management database. [Database triggers](https://www.postgresql.org/docs/16/sql-createtrigger.html) restrict ordinary changes and enforce the archival path. A database owner or superuser can disable triggers and rewrite local data. External receipts and independently protected storage are essential for detecting privileged changes. Follow the [OWASP guidance on log protection](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html).

Logical restores preserve the pending queue and pause delivery. For physical recovery isolate the sender before bringing the database online. Never run two writable copies of one stream. Compare the restored checkpoint with receiver receipts before resuming. If the receiver has a later sequence, reconcile missing history and divergent events first. A restored copy can reuse IDs already observed by the receiver.

The managed UI exposes `defnex_siem_pending`, `defnex_siem_paused`, `defnex_siem_oldest_pending_seconds` and `defnex_siem_queue_bytes` on its cached metrics endpoint. With the exporter configured and Prometheus alerts enabled, `DefnexSiemDelayed` signals paused delivery or an event waiting more than five minutes, subject to the configured alert grace period.

## Helm

Set `siem.existingSecret` to a dedicated Secret with keys `DEFNEX_SIEM_URL` and `hmac-key`. Use `siem.token=true` for a `token` key and `siem.privateCA=true` for `ca.crt`. The chart starts a separate sender deployment and allows it to reach bundled PostgreSQL. It does not enable capture automatically. Use `defnex metadata siem enable` once from a trusted administrative environment with the same URL. Keep sender keys out of workspace Secrets and allow outbound traffic only to the intended receiver and management database.
