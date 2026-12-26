-- Keep the original IDs and payload types. Only the live tables generate IDs.
-- archive::move_batch copies the live columns in order, followed by archived_at.
CREATE TABLE defnex.audit_events_archive (
    LIKE defnex.audit_events INCLUDING CONSTRAINTS,
    archived_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id)
);

CREATE TABLE defnex.pipeline_runs_archive (
    LIKE defnex.pipeline_runs INCLUDING CONSTRAINTS,
    archived_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id),
    CHECK (finished_at IS NOT NULL AND state IN ('stopped', 'error', 'interrupted')),
    FOREIGN KEY (pipeline_id) REFERENCES defnex.pipelines,
    FOREIGN KEY (workspace_version) REFERENCES defnex.workspace_versions
);

-- Run::acquire locks and validates the predecessor before writing takeover_of.
-- Its immutable ID may now identify a row in either table. The old self-FK
-- would block archiving the predecessor while its successor is still live.
ALTER TABLE defnex.pipeline_runs DROP CONSTRAINT pipeline_runs_takeover_of_fkey;

CREATE INDEX audit_events_retention ON defnex.audit_events (recorded_at, event_id);
CREATE INDEX pipeline_runs_retention ON defnex.pipeline_runs (finished_at, run_id)
    WHERE finished_at IS NOT NULL;
CREATE INDEX pipeline_runs_archive_history ON defnex.pipeline_runs_archive (pipeline_id, run_id DESC);

-- Both log views derive the same events. The constant discriminator lets
-- PostgreSQL prune the archive branch when the console requests live logs.
CREATE VIEW defnex.worker_log_events AS
SELECT r.archived, e.observed_at AS "timestamp", r.pipeline_id AS job_id, r.run_id,
       r.workspace_version, CASE WHEN e.event='takeover' THEN r.takeover_of END AS takeover_of,
       e.level, e.event, CASE WHEN e.event='error' THEN r.error_kind END AS error_kind,
       e.phase
FROM (
    SELECT false AS archived, r.pipeline_id, r.run_id, r.workspace_version, r.takeover_of,
           r.error_kind, r.started_at, r.running_at, r.batch_error_at, r.dlq_at,
           r.stop_requested_at, r.heartbeat_at, r.finished_at, s.effective_state
    FROM defnex.pipeline_runs r JOIN defnex.run_status s USING (run_id)
    UNION ALL
    SELECT true, pipeline_id, run_id, workspace_version, takeover_of,
           error_kind, started_at, running_at, batch_error_at, dlq_at,
           stop_requested_at, heartbeat_at, finished_at, state
    FROM defnex.pipeline_runs_archive
) r
CROSS JOIN LATERAL (VALUES
    (0, CASE WHEN r.takeover_of IS NOT NULL THEN r.started_at END, 'warn', 'takeover'),
    (1, r.started_at, 'info', 'starting'),
    (2, r.running_at, 'info', 'running'),
    (3, r.batch_error_at, 'warn', 'batch_error'),
    (4, r.dlq_at, 'error', 'dlq'),
    (5, r.stop_requested_at, 'info', 'stop_requested'),
    (6, CASE WHEN r.effective_state='interrupted' THEN r.heartbeat_at ELSE r.finished_at END,
        CASE WHEN r.effective_state='stopped' THEN 'info' ELSE 'error' END, r.effective_state)
) AS e(phase, observed_at, level, event)
WHERE e.observed_at IS NOT NULL;

CREATE OR REPLACE VIEW defnex.worker_logs AS
SELECT "timestamp", job_id, run_id, workspace_version, takeover_of, level, event, error_kind, phase
FROM defnex.worker_log_events WHERE NOT archived;

CREATE VIEW defnex.worker_logs_archive AS
SELECT "timestamp", job_id, run_id, workspace_version, takeover_of, level, event, error_kind, phase
FROM defnex.worker_log_events WHERE archived;
