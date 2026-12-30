-- Runs after schema DDL on first init. pipeline_user builds raw/staging/mart;
-- metabase_reader is read-only for dashboard queries.
GRANT USAGE, CREATE ON SCHEMA raw, staging, mart, ops TO pipeline_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA raw, staging, mart, ops TO pipeline_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA raw, staging, mart, ops TO pipeline_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA raw, staging, mart, ops GRANT ALL ON TABLES TO pipeline_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA raw, staging, mart, ops GRANT ALL ON SEQUENCES TO pipeline_user;
GRANT USAGE ON SCHEMA raw, staging, mart TO metabase_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA raw, staging, mart TO metabase_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA raw, staging, mart GRANT SELECT ON TABLES TO metabase_reader;
-- App databases are owned by their service roles, not the superuser.
ALTER DATABASE airflow OWNER TO airflow_user;
ALTER DATABASE metabase OWNER TO metabase_app;

-- dbt/pipeline create mart+staging tables AS pipeline_user, so default
-- privileges must be declared FOR ROLE pipeline_user; the superuser-run
-- statements above only cover objects the superuser creates. Without
-- these, metabase_reader gets permission denied on dbt-built tables.
ALTER DEFAULT PRIVILEGES FOR ROLE pipeline_user IN SCHEMA raw, staging, mart GRANT SELECT ON TABLES TO metabase_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE pipeline_user IN SCHEMA raw, staging, mart, ops GRANT ALL ON TABLES TO pipeline_user;
ALTER DEFAULT PRIVILEGES FOR ROLE pipeline_user IN SCHEMA raw, staging, mart, ops GRANT ALL ON SEQUENCES TO pipeline_user;
