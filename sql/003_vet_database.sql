-- HKJC Veterinary Records Database （傷患紀錄資料庫） — migration, additive only.
-- Run after 001_schema.sql. Does not modify any existing table.
--
-- Source: ovedatabase?SelDate=full — every CURRENT horse's incident
-- history on one page. Retired horses disappear from the page, so this
-- source has SURVIVORSHIP BIAS for historical training. It is kept
-- SEPARATE from raw.vet_record (unbiased race-day forward capture) and
-- must never be merged into it. One snapshot per capture date is kept
-- (snapshot_date in the PK) so retirements/changes stay auditable and
-- same-day reruns are idempotent upserts. detail_hash is part of the PK
-- because a horse can have two different incidents on one date.

CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.vet_database (
    snapshot_date  DATE NOT NULL,
    horse_id       TEXT NOT NULL,
    horse_name     TEXT,
    incident_date  DATE NOT NULL,
    detail         TEXT NOT NULL,
    detail_hash    TEXT NOT NULL,
    passed_date    DATE,
    loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (snapshot_date, horse_id, incident_date, detail_hash)
);

CREATE INDEX IF NOT EXISTS vet_database_horse_idx
    ON raw.vet_database (horse_id, incident_date);
CREATE INDEX IF NOT EXISTS vet_database_snapshot_idx
    ON raw.vet_database (snapshot_date);
