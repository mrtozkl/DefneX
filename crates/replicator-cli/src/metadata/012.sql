CREATE TABLE defnex.governance_policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    dual_approval boolean NOT NULL DEFAULT false,
    required_masks text[] NOT NULL DEFAULT '{}' CHECK (COALESCE(array_ndims(required_masks),1)=1 AND array_position(required_masks,NULL) IS NULL)
);
INSERT INTO defnex.governance_policy DEFAULT VALUES;

-- A pending decision grants no privileges. Recheck the caller and current
-- state in the same transaction as the protected write.
CREATE TABLE defnex.pending_approvals (
    operation text NOT NULL CHECK (operation IN ('rollback','reset')),
    resource text NOT NULL,
    revision text NOT NULL,
    request_id uuid NOT NULL DEFAULT gen_random_uuid(),
    requested_by text NOT NULL,
    expires_at timestamptz NOT NULL DEFAULT clock_timestamp() + interval '10 minutes',
    PRIMARY KEY (operation,resource)
);
