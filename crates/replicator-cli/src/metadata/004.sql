-- No credentials or endpoints here. The destination fingerprint partitions
-- receipts, so moving to another bucket or prefix can backfill all old history.
CREATE TABLE defnex.s3_archive_schedule (
    destination text PRIMARY KEY,
    policy_version bigint NOT NULL,
    next_run_at timestamptz NOT NULL,
    failures integer NOT NULL DEFAULT 0,
    last_error text
);

-- Keep the exact bytes across crashes, including a PUT whose result is unknown.
-- Clear the temporary gzip copy only after the successful verification GET.
CREATE TABLE defnex.s3_archive_batches (
    batch_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    destination text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('audit','runs')),
    object_key text NOT NULL,
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    record_count bigint NOT NULL CHECK (record_count > 0),
    compressed_bytes bigint NOT NULL CHECK (compressed_bytes > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    verified_at timestamptz,
    verification_failed_at timestamptz,
    pending_gzip bytea,
    CHECK ((verified_at IS NULL) = (pending_gzip IS NOT NULL)),
    CHECK (octet_length(pending_gzip) = compressed_bytes),
    UNIQUE (destination, object_key),
    UNIQUE (destination, kind, batch_id)
);
CREATE UNIQUE INDEX s3_archive_pending ON defnex.s3_archive_batches (destination, kind)
    WHERE verified_at IS NULL;
CREATE INDEX s3_archive_alert ON defnex.s3_archive_batches (destination)
    WHERE verification_failed_at IS NOT NULL;

-- A high-water mark alone would skip late arrivals and older IDs selected
-- out of order by SKIP LOCKED or by run completion time.
CREATE TABLE defnex.s3_archive_items (
    destination text NOT NULL,
    kind text NOT NULL,
    record_id bigint NOT NULL,
    batch_id bigint NOT NULL,
    PRIMARY KEY (destination,kind,record_id),
    FOREIGN KEY (destination,kind,batch_id)
        REFERENCES defnex.s3_archive_batches (destination,kind,batch_id)
);
