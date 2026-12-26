-- Ephemeral authentication state. Sessions must not return after failover
-- or a logical restore. Persist digests only, never bearer credentials.
CREATE UNLOGGED TABLE defnex.ui_sessions (
    session_id text PRIMARY KEY CHECK (length(session_id)=64),
    provider text NOT NULL,
    username text NOT NULL,
    issued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL
);
CREATE INDEX ui_sessions_expiration ON defnex.ui_sessions(expires_at);
CREATE INDEX ui_sessions_actor ON defnex.ui_sessions(provider,username);
CREATE UNLOGGED TABLE defnex.login_windows (
    bucket text PRIMARY KEY,
    until_at timestamptz NOT NULL,
    attempts integer NOT NULL CHECK (attempts>0)
);
CREATE INDEX login_windows_expiration ON defnex.login_windows(until_at);
