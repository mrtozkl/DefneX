-- Run once on the PostgreSQL destination as the owner of defnex_control.
CREATE SCHEMA IF NOT EXISTS defnex_control;
CREATE TABLE IF NOT EXISTS defnex_control.snapshot_plans (
  pipeline_id text PRIMARY KEY,
  plan_id bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
  boundary text NOT NULL,
  header bytea NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS defnex_control.snapshot_parts (
  plan_id bigint NOT NULL REFERENCES defnex_control.snapshot_plans(plan_id) ON DELETE CASCADE,
  part_no bigint NOT NULL CHECK (part_no > 0),
  payload bytea,
  completed_at timestamptz,
  CHECK ((payload IS NULL) = (completed_at IS NOT NULL)),
  PRIMARY KEY(plan_id,part_no)
);
CREATE INDEX IF NOT EXISTS defnex_pending_parts ON defnex_control.snapshot_parts(plan_id,part_no)
    WHERE payload IS NOT NULL;
REVOKE ALL ON defnex_control.snapshot_parts, defnex_control.snapshot_plans FROM PUBLIC;
