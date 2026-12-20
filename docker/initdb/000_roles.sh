#!/bin/bash
# Least-privilege roles, created once on first postgres init.
# Passwords come from .env via docker-compose environment; never hard-code.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
CREATE ROLE airflow_user LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
CREATE ROLE pipeline_user LOGIN PASSWORD '${PIPELINE_DB_PASSWORD}';
CREATE ROLE metabase_app LOGIN PASSWORD '${METABASE_DB_PASSWORD}';
CREATE ROLE metabase_reader LOGIN PASSWORD '${METABASE_READER_PASSWORD}';
SQL
