-- Independent opt-in. The row serializes policy changes, holds and the final
-- deletion transaction. Never hold it while waiting for the object store.
CREATE TABLE defnex.cleanup_policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    enabled boolean NOT NULL DEFAULT false,
    days integer NOT NULL DEFAULT 90 CHECK (days BETWEEN 1 AND 36500),
    destination text,
    next_run_at timestamptz,
    last_run_at timestamptz,
    last_deleted bigint NOT NULL DEFAULT 0,
    last_error text,
    CHECK (enabled = (destination IS NOT NULL) AND enabled = (next_run_at IS NOT NULL))
);
INSERT INTO defnex.cleanup_policy DEFAULT VALUES;

-- Release is a state transition. Keep the case reference and both actors.
CREATE TABLE defnex.archive_holds (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    scope text NOT NULL CHECK (scope IN ('all','audit','runs','job')),
    job_id text,
    case_ref text NOT NULL CHECK (case_ref ~ '^[A-Za-z0-9_.-]{1,80}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    created_by text NOT NULL,
    released_at timestamptz,
    released_by text,
    CHECK ((scope='job') = (job_id IS NOT NULL) AND btrim(job_id) <> ''),
    CHECK ((released_at IS NULL) = (released_by IS NULL))
);
CREATE UNIQUE INDEX active_archive_hold ON defnex.archive_holds (scope,coalesce(job_id,''),case_ref)
    WHERE released_at IS NULL;
CREATE INDEX archive_batch_members ON defnex.s3_archive_items (batch_id,record_id);

-- IDs remain in s3_archive_items after local cleanup. Joining the local archive
-- here excludes already removed records and never touches live tables.
CREATE VIEW defnex.cleanup_candidates AS
SELECT i.destination, i.batch_id, i.kind, i.record_id, a.archived_at,
    EXISTS (
        SELECT 1 FROM defnex.archive_holds h WHERE h.released_at IS NULL
        AND (h.scope IN ('all','audit') OR (h.scope='job' AND (
            h.job_id = a.payload::jsonb->>'job_id'
            OR h.job_id = a.payload::jsonb#>>'{target,job_id}'
            OR (a.payload::jsonb#>'{resources,pipelines}') ? h.job_id
            OR (a.payload::jsonb->'changes') @> jsonb_build_array(
                jsonb_build_object('resource','pipeline','id',h.job_id))
        )))
    ) AS held
FROM defnex.audit_events_archive a
JOIN defnex.s3_archive_items i ON i.kind='audit' AND i.record_id=a.event_id
JOIN defnex.s3_archive_batches b ON b.batch_id=i.batch_id
WHERE b.verified_at IS NOT NULL AND b.verification_failed_at IS NULL
UNION ALL
SELECT i.destination, i.batch_id, i.kind, i.record_id, r.archived_at,
    EXISTS (
        SELECT 1 FROM defnex.archive_holds h WHERE h.released_at IS NULL
        AND (h.scope IN ('all','runs') OR (h.scope='job' AND h.job_id=r.pipeline_id))
    ) AS held
FROM defnex.pipeline_runs_archive r
JOIN defnex.s3_archive_items i ON i.kind='runs' AND i.record_id=r.run_id
JOIN defnex.s3_archive_batches b ON b.batch_id=i.batch_id
WHERE b.verified_at IS NOT NULL AND b.verification_failed_at IS NULL;
