-- Lock this single row while moving a batch. Its due date and the move commit together.
CREATE TABLE defnex.retention_policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version bigint NOT NULL DEFAULT 1 CHECK (version >= 1),
    enabled boolean NOT NULL DEFAULT false,
    audit_days integer NOT NULL DEFAULT 90 CHECK (audit_days BETWEEN 1 AND 36500),
    run_days integer NOT NULL DEFAULT 90 CHECK (run_days BETWEEN 1 AND 36500),
    batch_size bigint NOT NULL DEFAULT 1000 CHECK (batch_size BETWEEN 1 AND 10000),
    interval_minutes integer NOT NULL DEFAULT 60 CHECK (interval_minutes BETWEEN 1 AND 10080),
    warn_mib integer NOT NULL DEFAULT 1024 CHECK (warn_mib BETWEEN 1 AND 1048576),
    updated_at timestamptz NOT NULL DEFAULT now(),
    updated_by text NOT NULL DEFAULT 'bootstrap',
    next_run_at timestamptz,
    last_run_at timestamptz,
    last_error text,
    last_audit bigint NOT NULL DEFAULT 0,
    last_runs bigint NOT NULL DEFAULT 0,
    CHECK (enabled = (next_run_at IS NOT NULL))
);
INSERT INTO defnex.retention_policy DEFAULT VALUES;
