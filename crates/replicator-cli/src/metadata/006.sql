-- One dedicated agent handles interactive work without giving the console
-- credentials for object storage or the isolated recovery endpoint.
CREATE TABLE defnex.backup_agent (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version bigint NOT NULL DEFAULT 1,
    last_seen timestamptz,
    destination text,
    recovery_db text
);
INSERT INTO defnex.backup_agent DEFAULT VALUES;
CREATE TABLE defnex.backup_jobs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    operation text NOT NULL CHECK (operation IN ('backup','verify','restore')),
    state text NOT NULL CHECK (state IN ('queued','running','succeeded','failed','interrupted')),
    actor text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    destination text NOT NULL,
    backup_id text CHECK (backup_id ~ '^[a-f0-9]{64}$'),
    bytes bigint CHECK (bytes>0),
    recovery_db text,
    CHECK ((operation='restore')=(recovery_db IS NOT NULL))
);
CREATE UNIQUE INDEX one_interactive_backup ON defnex.backup_jobs ((true)) WHERE state IN ('queued','running');
CREATE INDEX backup_receipts ON defnex.backup_jobs (destination,backup_id) WHERE state='succeeded' AND operation='backup';
