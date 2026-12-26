-- Install in the destination database. Grant the worker SELECT, INSERT, UPDATE.
CREATE TABLE dbo.defnex_delivery_receipts (
    pipeline_id nvarchar(256) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,
    run_id bigint NOT NULL CHECK (run_id > 0),
    batch_seq bigint NOT NULL CHECK (batch_seq >= 0),
    digest nvarchar(64) NOT NULL
);
