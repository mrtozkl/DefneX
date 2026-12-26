-- Persist only the redacted JSON line emitted by the console audit middleware.
CREATE TABLE defnex.audit_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    payload text NOT NULL CHECK ((payload::json ->> 'type') IS NOT DISTINCT FROM 'defnex.audit')
);

-- Keep each transition once, atomically with the corresponding run update.
-- A short run may finish before the first heartbeat, in which case the first
-- observation of running, batch errors or DLQ activity is the final update.
ALTER TABLE defnex.pipeline_runs
    ADD COLUMN running_at timestamptz,
    ADD COLUMN batch_error_at timestamptz,
    ADD COLUMN dlq_at timestamptz,
    ADD COLUMN error_kind text CHECK (error_kind IN (
        'Transient','Fatal','Config','Mapping','Protocol','Checkpoint',
        'CheckpointCorruption','Cancelled'
    ));

CREATE VIEW defnex.worker_logs AS
SELECT e.observed_at AS "timestamp", r.pipeline_id AS job_id, r.run_id,
       r.workspace_version, CASE WHEN e.event='takeover' THEN r.takeover_of END AS takeover_of,
       e.level, e.event, CASE WHEN e.event='error' THEN r.error_kind END AS error_kind,
       e.phase
FROM defnex.pipeline_runs r
JOIN defnex.run_status s USING (run_id)
CROSS JOIN LATERAL (VALUES
    (0, CASE WHEN r.takeover_of IS NOT NULL THEN r.started_at END, 'warn', 'takeover'),
    (1, r.started_at, 'info', 'starting'),
    (2, r.running_at, 'info', 'running'),
    (3, r.batch_error_at, 'warn', 'batch_error'),
    (4, r.dlq_at, 'error', 'dlq'),
    (5, r.stop_requested_at, 'info', 'stop_requested'),
    (6, CASE WHEN s.effective_state='interrupted' THEN r.heartbeat_at ELSE r.finished_at END,
        CASE WHEN s.effective_state='stopped' THEN 'info' ELSE 'error' END, s.effective_state)
) AS e(phase, observed_at, level, event)
WHERE e.observed_at IS NOT NULL;
