-- HKJC veterinary records （傷患紀錄） — migration, additive only.
-- Run after 001_schema.sql. Does not modify any existing table.
--
-- Source page only serves the NEXT race meeting, so rows accumulate
-- forward from first capture; there is no historical backfill.
-- One row per incident as shown on that meeting's racecard page.
-- The same incident reappears on later meetings' pages under a new
-- race_date (it is part of the horse's history) — that is intentional:
-- race_date records "as published before this race", which is exactly
-- the as-of snapshot the ML features need. detail_hash is part of the
-- PK because a horse can have two different incidents on one date.

CREATE TABLE IF NOT EXISTS raw.vet_record (
    race_date               DATE NOT NULL,
    venue                   TEXT NOT NULL CHECK (venue IN ('ST','HV')),
    race_no                 INT  NOT NULL,
    horse_no                INT,
    horse_name              TEXT,
    horse_id                TEXT NOT NULL,
    incident_date           DATE NOT NULL CHECK (incident_date < race_date),
    detail                  TEXT NOT NULL,
    detail_hash             TEXT NOT NULL,
    passed_date             DATE,
    is_reserve              BOOLEAN NOT NULL DEFAULT FALSE,
    is_bold_since_last_run  BOOLEAN NOT NULL DEFAULT FALSE,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (race_date, venue, race_no, horse_id, incident_date, detail_hash)
);

CREATE INDEX IF NOT EXISTS vet_record_horse_idx
    ON raw.vet_record (horse_id, incident_date);
CREATE INDEX IF NOT EXISTS vet_record_race_idx
    ON raw.vet_record (race_date, venue, race_no);

-- Allow the manifest to record veterinary-record pages too.
-- (001_schema.sql check constraint lists the original five source types;
-- widen it if present. Safe to run repeatedly.)
DO $$
BEGIN
    ALTER TABLE ops.raw_html_manifest
        DROP CONSTRAINT IF EXISTS raw_html_manifest_source_type_check;
    ALTER TABLE ops.raw_html_manifest
        ADD CONSTRAINT raw_html_manifest_source_type_check
        CHECK (source_type IN ('calendar','racing_result','sectional',
                               'dividend','horse_info','vet_record'));
EXCEPTION WHEN undefined_table THEN
    NULL;  -- ops schema not created yet; re-run after 001_schema.sql
END $$;
