CREATE TABLE defnex.pipelines (
    pipeline_id text PRIMARY KEY CHECK (btrim(pipeline_id) <> ''),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE defnex.checkpoints (
    pipeline_id text PRIMARY KEY REFERENCES defnex.pipelines,
    batch_seq bigint NOT NULL CHECK (batch_seq >= 0),
    payload text NOT NULL,
    saved_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE defnex.pipeline_runs (
    run_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline_id text NOT NULL REFERENCES defnex.pipelines,
    source_engine text NOT NULL,
    target_engine text NOT NULL,
    backend_pid integer NOT NULL DEFAULT pg_backend_pid(),
    started_at timestamptz NOT NULL DEFAULT now(),
    heartbeat_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    state text NOT NULL CHECK (state IN ('starting','running','stopped','error','interrupted')),
    batches_committed bigint NOT NULL DEFAULT 0,
    events_applied bigint NOT NULL DEFAULT 0,
    batch_errors bigint NOT NULL DEFAULT 0,
    dlq_records bigint NOT NULL DEFAULT 0
);
CREATE INDEX pipeline_runs_history ON defnex.pipeline_runs (pipeline_id, run_id DESC);
CREATE UNIQUE INDEX one_active_run ON defnex.pipeline_runs (pipeline_id) WHERE finished_at IS NULL;

-- Report a crashed worker immediately, even before the next owner closes its run.
CREATE VIEW defnex.run_status AS
SELECT r.*, CASE WHEN finished_at IS NULL AND NOT EXISTS (
    SELECT 1 FROM pg_locks l
    WHERE l.locktype = 'advisory' AND l.granted AND l.pid = r.backend_pid
      AND l.classid = 160370001 AND l.objid = hashtext(r.pipeline_id)::oid AND l.objsubid = 2
) THEN 'interrupted' ELSE r.state END AS effective_state
FROM defnex.pipeline_runs r;

INSERT INTO defnex.schema_migrations (version) VALUES (1);
