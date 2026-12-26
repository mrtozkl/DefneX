-- Provision in the target database as its owner. Grant only the replication
-- role USAGE on this schema and SELECT, INSERT, UPDATE on this table.
CREATE SCHEMA IF NOT EXISTS defnex_control;
CREATE TABLE IF NOT EXISTS defnex_control.transaction_receipts (
    pipeline_id text PRIMARY KEY,
    slot_name text NOT NULL,
    commit_lsn pg_lsn NOT NULL DEFAULT '0/0',
    payload_sha256 bytea,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((commit_lsn = '0/0' AND payload_sha256 IS NULL) OR
           (commit_lsn > '0/0' AND payload_sha256 IS NOT NULL AND octet_length(payload_sha256)=32))
);
-- Grant the replication role SELECT, INSERT only on this baseline table.
CREATE TABLE IF NOT EXISTS defnex_control.source_relations (
    pipeline_id text NOT NULL REFERENCES defnex_control.transaction_receipts(pipeline_id),
    relation_oid bigint NOT NULL,
    namespace text NOT NULL,
    relation_name text NOT NULL,
    layout_sha256 bytea NOT NULL CHECK (octet_length(layout_sha256)=32),
    PRIMARY KEY (pipeline_id,relation_oid),
    UNIQUE (pipeline_id,namespace,relation_name)
);
