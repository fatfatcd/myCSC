CREATE TABLE csc_constraint (
    type text PRIMARY KEY,
    pattern text NOT NULL,
    description text NOT NULL DEFAULT '',
    updated_by text NOT NULL CHECK (updated_by <> ''),
    updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE csc_model (
    category text PRIMARY KEY,
    parent_category text REFERENCES csc_model(category),
    fields jsonb NOT NULL CHECK (jsonb_typeof(fields) = 'object'),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    updated_by text NOT NULL CHECK (updated_by <> ''),
    updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
);
