-- Executed once by the official PostgreSQL image on an empty data volume.
\set ON_ERROR_STOP on
\getenv app_password DEFNEX_METADATA_PASSWORD
BEGIN;
CREATE ROLE defnex LOGIN PASSWORD :'app_password';
REVOKE ALL ON DATABASE defnex FROM PUBLIC;
GRANT CONNECT, CREATE ON DATABASE defnex TO defnex;
COMMIT;
\unset app_password
