-- One unresolved delivery per job. No row data or driver error text.
CREATE TABLE defnex.pending_deliveries (
    delivery_id bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    pipeline_id text PRIMARY KEY REFERENCES defnex.pipelines,
    run_id bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    previous_seq bigint NOT NULL,
    proposed text NOT NULL
);
CREATE TABLE defnex.catalog_contracts (
    pipeline_id text NOT NULL,
    workspace_version bigint NOT NULL REFERENCES defnex.workspace_versions(version),
    captured_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    definition jsonb NOT NULL,
    PRIMARY KEY(pipeline_id,workspace_version)
);
