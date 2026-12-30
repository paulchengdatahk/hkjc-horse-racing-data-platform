-- HKJC local warehouse DDL — Postgres 16
-- Source: ~/workspace/your_files/hkjc_schema_phase0.md §4 (approved 2026-12-11)
-- race_id = YYYY-MM-DD-VENUE-RACENO, e.g. 2026-12-09-HV-1
-- jockey_id / trainer_id are HKJC link codes (e.g. AVB, CCW), NOT Chinese names.
-- All loads are ON CONFLICT upserts; nothing in this schema is append-only.
-- NOTE: this DDL is the durable deliverable. A Postgres cluster installed
-- under /var/lib/postgresql on this VM will NOT survive a VM replacement;
-- re-run this file against a fresh Postgres 16 to recreate the database.

CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;

-- ---------------------------------------------------------------- ops
CREATE TABLE IF NOT EXISTS ops.raw_html_manifest (
    html_id      SERIAL PRIMARY KEY,
    source_type  TEXT NOT NULL CHECK (source_type IN ('calendar','racing_result','sectional','dividend','horse_info')),
    race_date    DATE,
    race_no      INT,
    venue        TEXT CHECK (venue IS NULL OR venue IN ('ST','HV')),
    horse_id     TEXT,
    file_path    TEXT NOT NULL,
    source_url   TEXT,
    sha256       TEXT,
    http_status  INT,
    downloaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_type, file_path)
);

CREATE TABLE IF NOT EXISTS ops.ingestion_state (
    race_date          DATE NOT NULL,
    venue              TEXT NOT NULL CHECK (venue IN ('ST','HV')),
    expected_races     INT,          -- NULL = unknown, never 0 as a placeholder
    completed_races    INT NOT NULL DEFAULT 0,
    cancelled_races    INT NOT NULL DEFAULT 0,
    missing_races      INT NOT NULL DEFAULT 0,
    racing_result_races INT NOT NULL DEFAULT 0,
    sectional_done     BOOLEAN NOT NULL DEFAULT FALSE,
    dividend_done      BOOLEAN NOT NULL DEFAULT FALSE,
    status             TEXT NOT NULL DEFAULT 'pending'
                       CHECK (status IN ('pending','partial','complete','failed','cancelled_meeting')),
    last_error         TEXT,
    -- Results-only scope is tracked separately: status above is the
    -- full pipeline (results + sectional + dividend), while
    -- results_status covers calendar + race + race_result only.
    results_status     TEXT NOT NULL DEFAULT 'pending'
                       CHECK (results_status IN ('pending','partial','complete','failed','cancelled_meeting')),
    results_expected_races INT,
    results_completed_races INT NOT NULL DEFAULT 0,
    results_cancelled_races INT NOT NULL DEFAULT 0,
    results_missing_races INT NOT NULL DEFAULT 0,
    results_result_rows INT NOT NULL DEFAULT 0,
    results_jockey_id_null_rows INT NOT NULL DEFAULT 0,
    results_trainer_id_null_rows INT NOT NULL DEFAULT 0,
    results_last_error TEXT,
    results_updated_at TIMESTAMPTZ,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (race_date, venue)
);

CREATE TABLE IF NOT EXISTS ops.run_log (
    run_id        SERIAL PRIMARY KEY,
    run_date      DATE,
    step          TEXT NOT NULL CHECK (step IN ('download','parse','load','validate','dbt','horse_info')),
    status        TEXT NOT NULL CHECK (status IN ('success','failed')),
    rows_affected INT NOT NULL DEFAULT 0,
    error_message TEXT,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ
);

-- ---------------------------------------------------------------- raw
CREATE TABLE IF NOT EXISTS raw.racing_calendar (
    race_date      DATE NOT NULL,
    venue          TEXT NOT NULL CHECK (venue IN ('ST','HV')),
    race_count     INT,              -- NULL = unknown, never 0 as a placeholder
    source_html_id INT REFERENCES ops.raw_html_manifest(html_id),
    loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (race_date, venue)
);

CREATE TABLE IF NOT EXISTS raw.race (
    race_id        TEXT PRIMARY KEY, -- YYYY-MM-DD-VENUE-RACENO
    race_date      DATE NOT NULL,
    race_no        INT NOT NULL,
    venue          TEXT NOT NULL CHECK (venue IN ('ST','HV')),
    race_name      TEXT,             -- extracted from race_tab, e.g. 禮頓讓賽
    class          TEXT,
    distance_m     INT,
    marks          TEXT,
    going          TEXT,
    course         TEXT,
    status         TEXT NOT NULL DEFAULT 'completed'
                   CHECK (status IN ('scheduled','completed','cancelled','unknown')),
    source_html_id INT REFERENCES ops.raw_html_manifest(html_id),
    loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.race_result (
    race_id              TEXT NOT NULL REFERENCES raw.race(race_id),
    horse_id             TEXT NOT NULL,
    horse_name           TEXT,
    horse_source_ref     TEXT,       -- e.g. HK_2025_L201
    horse_no             INT,
    finish_position      TEXT,       -- raw text; '平頭馬' etc. kept, never cleaned here
    status               TEXT NOT NULL DEFAULT 'completed'
                         CHECK (status IN ('completed','withdrawn')),
    jockey_id            TEXT,       -- HKJC code, e.g. AVB; NULL for withdrawn horses
    jockey_name          TEXT,
    trainer_id           TEXT,       -- HKJC code, e.g. CCW
    trainer_name         TEXT,
    actual_weight        INT,
    horse_weight         INT,
    draw                 INT,
    lbw                  TEXT,
    running_position_raw TEXT,
    finish_time_raw      TEXT,
    win_odds_raw         TEXT,
    source_html_id       INT REFERENCES ops.raw_html_manifest(html_id),
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (race_id, horse_id)
);

CREATE TABLE IF NOT EXISTS raw.sectional_result (
    race_id         TEXT NOT NULL,
    race_date       DATE NOT NULL,
    race_no         INT NOT NULL,
    horse_id        TEXT NOT NULL,
    horse_name      TEXT,
    horse_no        INT,
    finishing_order TEXT,
    finish_time_raw TEXT,
    section_1_sec   NUMERIC,
    section_2_sec   NUMERIC,
    section_3_sec   NUMERIC,
    section_4_sec   NUMERIC,
    section_5_sec   NUMERIC,
    section_6_sec   NUMERIC,
    source_html_id  INT REFERENCES ops.raw_html_manifest(html_id),
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (race_id, horse_id)
);

CREATE TABLE IF NOT EXISTS raw.dividend (
    race_id              TEXT NOT NULL,
    race_date            DATE NOT NULL,
    race_no              INT NOT NULL,
    pool                 TEXT NOT NULL,
    winning_combination  TEXT NOT NULL,
    dividend_raw         TEXT,
    source_html_id       INT REFERENCES ops.raw_html_manifest(html_id),
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (race_id, pool, winning_combination)
);

CREATE TABLE IF NOT EXISTS raw.horse_info (
    horse_id            TEXT PRIMARY KEY,  -- e.g. H200
    horse_name          TEXT,
    origin_country      TEXT,
    age                 INT,
    colour              TEXT,
    gender              TEXT,
    import_type         TEXT,
    owner               TEXT,
    trainer_name        TEXT,              -- kept (old code dropped it)
    rating_current      INT,               -- kept (old code dropped it)
    rating_season_start INT,               -- kept (old code dropped it)
    sire                TEXT,
    dam                 TEXT,
    dams_sire           TEXT,
    import_date         DATE,
    first_seen_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_html_id      INT REFERENCES ops.raw_html_manifest(html_id)
);
