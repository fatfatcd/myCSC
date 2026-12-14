-- Commit the intent before publishing. An interrupted attempt remains UNKNOWN.
CREATE TABLE IF NOT EXISTS csc_rollback_audit (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    attempted_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    actor text NOT NULL,
    tenant text NOT NULL,
    category text NOT NULL,
    config_id text NOT NULL,
    history_id bigint NOT NULL,
    result text NOT NULL DEFAULT 'UNKNOWN'
);
