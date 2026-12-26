-- Install as the database owner on the target before enabling target_fencing.
-- Grant the worker USAGE on defnex_control and SELECT, INSERT, UPDATE on worker_epochs.
CREATE SCHEMA IF NOT EXISTS defnex_control;
CREATE TABLE IF NOT EXISTS defnex_control.worker_epochs (
    pipeline_id text PRIMARY KEY,
    epoch bigint NOT NULL CHECK (epoch > 0),
    claimed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
