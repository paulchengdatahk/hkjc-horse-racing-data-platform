-- Runs once, on first init of the postgres container, after
-- 001_schema.sql has created the warehouse (raw / staging / mart).
-- Airflow metadata and Metabase's application database are SEPARATE
-- databases on the same server, per the approved Phase 0 schema.
CREATE DATABASE airflow;
CREATE DATABASE metabase;
