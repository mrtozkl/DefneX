# Initial copy integration tests

Use isolated development instances only. The ignored tests write data, start a SQL Server Agent job and use local administrator accounts. Set the listed password variables in the process environment. Run each test once per fresh fixture. No production credentials or endpoints are needed.

## SQL Server 2022 Developer

Use localhost port 14333 with SQL Server Agent enabled and set `DEFNEX_TEST_SQL_PASSWORD` for `sa`. Run the following in sqlcmd.

```sql
CREATE DATABASE defnex;
GO
ALTER DATABASE defnex SET ALLOW_SNAPSHOT_ISOLATION ON;
GO
USE defnex;
GO
EXEC sys.sp_cdc_enable_db;
CREATE TABLE dbo.orders (id int PRIMARY KEY, item nvarchar(30));
CREATE TABLE dbo.empty_orders (id int PRIMARY KEY, item nvarchar(30));
EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='orders', @role_name=NULL, @supports_net_changes=0;
EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='empty_orders', @role_name=NULL, @supports_net_changes=0;
INSERT dbo.orders VALUES (1,N'one'),(2,N'two'),(3,N'three');
GO
```

Wait for all three inserts to appear in `cdc.dbo_orders_CT` and for both capture instances to have valid minimum LSNs. Pause capture in the same database.

```sql
EXEC sys.sp_cdc_stop_job @job_type=N'capture';
GO
```

Once the job stops, run `INSERT dbo.orders VALUES (4,N'lag');`. Run `cargo test --locked -p replicator-connectors sql_server_live_handoff -- --ignored`. The test resumes capture after concurrent writes and compares the replay with uninterrupted CDC.

## Oracle Free 23.9

Expose service `FREE` on localhost port 15331. Set `DEFNEX_TEST_ORACLE_PASSWORD` for SYSTEM. In a fresh root container with supplemental logging, use a disposable password for the table owner.

```sql
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
CREATE USER C##DEFNE IDENTIFIED BY "&fixture_password" CONTAINER=ALL;
ALTER USER C##DEFNE QUOTA 5M ON USERS;
CREATE TABLE C##DEFNE.ORDERS (ID NUMBER(9) PRIMARY KEY, ITEM VARCHAR2(64)) TABLESPACE USERS;
CREATE TABLE C##DEFNE.EMPTY_ORDERS (ID NUMBER(9) PRIMARY KEY, ITEM VARCHAR2(64)) TABLESPACE USERS;
ALTER TABLE C##DEFNE.ORDERS ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
INSERT INTO C##DEFNE.ORDERS VALUES (1,'Laurel');
INSERT INTO C##DEFNE.ORDERS VALUES (2,'Cedar');
COMMIT;
```

Run `cargo test --locked -p replicator-connectors oracle_live_handoff -- --ignored`. The test exercises an expired SCN and restarts between two records of the same transaction.

## Couchbase Community 7.6.2

Use a single Docker container named `defnex-test-cb33` with its KV service at localhost port 11210, the bundled `cbc` CLI, and `DEFNEX_TEST_CB_PASSWORD` for Administrator. Create two Couchbase buckets named `orders` and `empty_orders` with 1024 vBuckets and zero replicas. Insert a JSON document with key `laurel` in the default collection of `orders`. Leave the second bucket empty.

Run `cargo test --locked -p replicator-connectors couchbase_live_handoff -- --ignored`. A regular unit test simulates missing vBuckets, sequence regression and UUID change. The live test compares two CDC runs after a bounded backfill.

Dispose of the instances after testing.
