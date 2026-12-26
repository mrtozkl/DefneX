CREATE TABLE defnex.reconcile_reports (
    report_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline_id text NOT NULL,
    workspace_version bigint NOT NULL REFERENCES defnex.workspace_versions(version),
    mapping_no integer NOT NULL CHECK (mapping_no > 0),
    after_key bigint,
    page_size integer NOT NULL CHECK (page_size BETWEEN 1 AND 5000),
    next_key bigint,
    summary jsonb NOT NULL,
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint)=32),
    created_at timestamptz NOT NULL DEFAULT now(),
    state text NOT NULL CHECK (state IN ('matched','review','applying','applied','expired')),
    approved_at timestamptz
);
CREATE INDEX reconcile_latest ON defnex.reconcile_reports(pipeline_id, workspace_version, mapping_no, report_id DESC);
