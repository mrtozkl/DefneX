-- One immutable workspace snapshot per successful save. Its highest version is active.
CREATE TABLE defnex.workspace_versions (
    version bigint PRIMARY KEY CHECK (version > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    actor text NOT NULL,
    rollback_from bigint REFERENCES defnex.workspace_versions(version),
    workspace jsonb NOT NULL CHECK (
        jsonb_typeof(workspace -> 'databases') = 'object'
        AND jsonb_typeof(workspace -> 'jobs') = 'array'
        AND workspace ?& ARRAY['databases','jobs']
    )
);
ALTER TABLE defnex.pipeline_runs
    ADD COLUMN stop_requested boolean NOT NULL DEFAULT false,
    ADD COLUMN stop_requested_at timestamptz,
    ADD COLUMN takeover_of bigint REFERENCES defnex.pipeline_runs(run_id),
    ADD COLUMN workspace_version bigint REFERENCES defnex.workspace_versions(version);

CREATE VIEW defnex.current_workspace AS
    SELECT version, workspace FROM defnex.workspace_versions ORDER BY version DESC LIMIT 1;
CREATE VIEW defnex.connections AS
    SELECT version, d.key AS connection_id, d.value AS definition
    FROM defnex.current_workspace, LATERAL jsonb_each(workspace -> 'databases') d;
CREATE VIEW defnex.workspace_jobs AS
    SELECT version, j ->> 'job_id' AS pipeline_id, j AS definition
    FROM defnex.current_workspace, LATERAL jsonb_array_elements(workspace -> 'jobs') j;
CREATE VIEW defnex.mappings AS
    SELECT version, pipeline_id, m.ordinality AS mapping_index, m.value AS definition
    FROM defnex.workspace_jobs, LATERAL jsonb_array_elements(definition -> 'mappings') WITH ORDINALITY m;
