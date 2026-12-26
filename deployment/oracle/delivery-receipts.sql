-- Install in the destination account. Reserve this table for the worker.
CREATE TABLE defnex_delivery_receipts (
    pipeline_id VARCHAR2(256 CHAR) PRIMARY KEY,
    run_id NUMBER(19) NOT NULL CHECK (run_id > 0),
    batch_seq NUMBER(19) NOT NULL CHECK (batch_seq >= 0),
    digest VARCHAR2(64 CHAR) NOT NULL
);
