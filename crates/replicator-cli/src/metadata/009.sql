CREATE TABLE defnex.job_schedules (
    job_id text PRIMARY KEY,
    workspace_version bigint NOT NULL REFERENCES defnex.workspace_versions(version),
    revision bigint NOT NULL DEFAULT 1,
    next_run timestamptz,
    every_minutes integer NOT NULL CHECK (every_minutes BETWEEN 0 AND 525600),
    claimed_at timestamptz,
    outcome text NOT NULL CHECK (outcome IN ('scheduled','paused','claimed','started','skipped'))
);

CREATE INDEX job_schedules_due ON defnex.job_schedules(next_run) WHERE next_run IS NOT NULL;

CREATE TABLE defnex.schema_baselines (
    workspace_version bigint NOT NULL REFERENCES defnex.workspace_versions(version),
    database_id text NOT NULL,
    schema_name text NOT NULL,
    table_name text NOT NULL,
    revision bigint NOT NULL DEFAULT 1,
    captured_at timestamptz NOT NULL DEFAULT now(),
    columns_json jsonb NOT NULL CHECK (jsonb_typeof(columns_json) = 'array'),
    PRIMARY KEY (workspace_version, database_id, schema_name, table_name)
);
