CREATE TABLE csc_model_job (
    category text NOT NULL REFERENCES csc_model(category),
    version bigint NOT NULL,
    old_model jsonb NOT NULL,
    new_model jsonb NOT NULL,
    tenants jsonb NOT NULL,
    status text NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','FAILED','SUCCEEDED')),
    last_error text,
    PRIMARY KEY(category,version)
);
