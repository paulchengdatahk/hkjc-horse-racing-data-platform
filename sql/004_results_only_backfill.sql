-- Results-only historical backfill state.
-- Run after sql/001_schema.sql on an existing database.  Fresh Docker
-- installs also receive these columns from 001_schema.sql; every
-- statement here is idempotent so this file is safe to run either way.
--
-- ops.ingestion_state.status remains the FULL pipeline state
-- (results + sectional + dividend).  The results_* columns record the
-- narrower results-only scope separately, so a results-only complete
-- day can never masquerade as a full complete day.

ALTER TABLE ops.ingestion_state
    ADD COLUMN IF NOT EXISTS results_status TEXT NOT NULL DEFAULT 'pending',
    ADD COLUMN IF NOT EXISTS results_expected_races INT,
    ADD COLUMN IF NOT EXISTS results_completed_races INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS results_cancelled_races INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS results_missing_races INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS results_result_rows INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS results_jockey_id_null_rows INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS results_trainer_id_null_rows INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS results_last_error TEXT,
    ADD COLUMN IF NOT EXISTS results_updated_at TIMESTAMPTZ;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'ingestion_state_results_status_check'
          AND conrelid = 'ops.ingestion_state'::regclass
    ) THEN
        ALTER TABLE ops.ingestion_state
            ADD CONSTRAINT ingestion_state_results_status_check
            CHECK (results_status IN
                   ('pending','partial','complete','failed','cancelled_meeting'));
    END IF;
END $$;
