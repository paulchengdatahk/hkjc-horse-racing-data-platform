"""Reload the Postgres DB from HTML already on disk.

Use after a VM replacement wipes the Postgres cluster (the DB lives in
/var/lib/postgresql, which does NOT survive a VM reset; the HTML in
data/raw_html/ DOES survive, in ~/workspace). No HTTP requests are made.

Walks data/raw_html/{calendar,racing_result,sectional_result,dividend,
horse_info} and loads every file with the load_* upserts from
load_samples.py, then rebuilds ops.ingestion_state per race day from
what is actually in raw.* (a day is 'complete' only if it has race
results AND sectional AND dividend rows; otherwise 'partial' with the
missing part in last_error — backfill.py will resume it later).
Also records the two known special days (2026-09-20 cancelled
meeting, 2026-12-29 pending replacement).

Usage:
    python reload_from_disk.py [--dsn ...] [--ddl]
"""
import argparse
import os
import sys
from pathlib import Path

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
from backfill import (  # noqa: E402
    ensure_results_only_schema, insert_race_placeholder, record_special_days,
)
from load_samples import (  # noqa: E402
    DEFAULT_DSN, TABLES, counts, load_calendar, load_dividend,
    load_horse_info, load_racing_result, load_sectional, manifest_id,
)

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data" / "raw_html"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", default=os.environ.get("HKJC_DSN", DEFAULT_DSN))
    ap.add_argument("--ddl", action="store_true")
    args = ap.parse_args()
    conn = psycopg2.connect(args.dsn)
    try:
        ensure_results_only_schema(conn)
        with conn.cursor() as cur:
            if args.ddl:
                cur.execute((ROOT / "sql" / "001_schema.sql").read_text())
                cur.execute((ROOT / "sql" / "004_results_only_backfill.sql").read_text())
            n = {"calendar": 0, "race": 0, "result": 0, "sectional": 0, "dividend": 0, "horse_info": 0}
            for p in sorted((DATA / "calendar").glob("*.html")):
                n["calendar"] += load_calendar(cur, p)
            for p in sorted((DATA / "racing_result").glob("*.html")):
                r, rows = load_racing_result(cur, p)
                n["race"] += r
                n["result"] += rows
                if r == 0 and rows == 0:
                    # No result table in this file: the race row lives
                    # only in the backfill's placeholder (cancelled on
                    # explicit '取消' evidence, else 'unknown'). Without
                    # this, a reload loses cancelled races — e.g.
                    # 2026-11-14 race 6, whose file contains 取消.
                    # Filename: local_result_{YYYY-MM-DD}_{race_no}_{venue}.html
                    _, _, d, race_no, venue = p.stem.split("_")
                    race_id = f"{d}-{venue}-{race_no}"
                    text = p.read_text(encoding="utf-8", errors="ignore")
                    status = "cancelled" if "取消" in text else "unknown"
                    mid = manifest_id(cur, "racing_result", p, race_date=d,
                                      race_no=int(race_no), venue=venue)
                    insert_race_placeholder(cur, race_id, d, int(race_no),
                                            venue, status, mid)
                    n["race"] += 1
                    if status == "cancelled":
                        print(f"  restored cancelled race {race_id} from disk")
            for p in sorted((DATA / "sectional_result").glob("*.html")):
                n["sectional"] += load_sectional(cur, p)
            for p in sorted((DATA / "dividend").glob("*.html")):
                n["dividend"] += load_dividend(cur, p)
            for p in sorted((DATA / "horse_info").glob("*.html")):
                n["horse_info"] += load_horse_info(cur, p)
            print("loaded from disk:", n)
            # Rebuild ingestion_state from raw.* per day.
            cur.execute(
                """INSERT INTO ops.ingestion_state
                       (race_date, venue, expected_races, completed_races, cancelled_races,
                        missing_races, racing_result_races, sectional_done, dividend_done, status, last_error,
                        results_status, results_expected_races, results_completed_races,
                        results_cancelled_races, results_missing_races, results_result_rows,
                        results_jockey_id_null_rows, results_trainer_id_null_rows,
                        results_last_error, results_updated_at)
                   SELECT r.race_date, r.venue,
                          (SELECT max(race_no) FROM raw.race r2 WHERE r2.race_date=r.race_date AND r2.venue=r.venue),
                          count(DISTINCT CASE WHEN r.status='completed' THEN r.race_id END),
                          count(DISTINCT CASE WHEN r.status='cancelled' THEN r.race_id END),
                          0,
                          count(DISTINCT CASE WHEN r.status='completed' THEN r.race_id END),
                          EXISTS (SELECT 1 FROM raw.sectional_result s WHERE s.race_date=r.race_date),
                          EXISTS (SELECT 1 FROM raw.dividend d WHERE d.race_date=r.race_date),
                          CASE WHEN EXISTS (SELECT 1 FROM raw.sectional_result s WHERE s.race_date=r.race_date)
                                AND EXISTS (SELECT 1 FROM raw.dividend d WHERE d.race_date=r.race_date)
                               THEN 'complete' ELSE 'partial' END,
                          CASE WHEN NOT EXISTS (SELECT 1 FROM raw.sectional_result s WHERE s.race_date=r.race_date)
                               THEN 'sectional missing (rebuilt from disk)' END,
                          CASE WHEN count(DISTINCT CASE WHEN r.status='unknown' THEN r.race_id END) = 0
                                AND count(DISTINCT CASE WHEN r.status IN ('completed','cancelled') THEN r.race_id END)
                                    = (SELECT max(race_no) FROM raw.race r2 WHERE r2.race_date=r.race_date AND r2.venue=r.venue)
                               THEN 'complete' ELSE 'partial' END,
                          (SELECT max(race_no) FROM raw.race r2 WHERE r2.race_date=r.race_date AND r2.venue=r.venue),
                          count(DISTINCT CASE WHEN r.status='completed' THEN r.race_id END),
                          count(DISTINCT CASE WHEN r.status='cancelled' THEN r.race_id END),
                          count(DISTINCT CASE WHEN r.status='unknown' THEN r.race_id END),
                          count(rr.horse_id),
                          count(*) FILTER (WHERE rr.jockey_id IS NULL),
                          count(*) FILTER (WHERE rr.trainer_id IS NULL),
                          CASE WHEN count(DISTINCT CASE WHEN r.status='unknown' THEN r.race_id END) > 0
                               THEN 'unknown races rebuilt from disk; cancellation unverified' END,
                          now()
                   FROM raw.race r
                   LEFT JOIN raw.race_result rr ON rr.race_id = r.race_id
                   GROUP BY r.race_date, r.venue
                   ON CONFLICT (race_date, venue) DO UPDATE
                     SET expected_races = EXCLUDED.expected_races,
                         completed_races = EXCLUDED.completed_races,
                         cancelled_races = EXCLUDED.cancelled_races,
                         racing_result_races = EXCLUDED.racing_result_races,
                         sectional_done = EXCLUDED.sectional_done,
                         dividend_done = EXCLUDED.dividend_done,
                         status = EXCLUDED.status,
                         last_error = EXCLUDED.last_error,
                         results_status = EXCLUDED.results_status,
                         results_expected_races = EXCLUDED.results_expected_races,
                         results_completed_races = EXCLUDED.results_completed_races,
                         results_cancelled_races = EXCLUDED.results_cancelled_races,
                         results_missing_races = EXCLUDED.results_missing_races,
                         results_result_rows = EXCLUDED.results_result_rows,
                         results_jockey_id_null_rows = EXCLUDED.results_jockey_id_null_rows,
                         results_trainer_id_null_rows = EXCLUDED.results_trainer_id_null_rows,
                         results_last_error = EXCLUDED.results_last_error,
                         results_updated_at = now(),
                         updated_at = now()""")
            # Days with only sectional/dividend on disk but no race rows
            # (should not happen) are left for backfill to discover.
            print("table counts after reload:")
            for t, c in counts(cur).items():
                print(f"  {t}: {c}")
        conn.commit()
        record_special_days(conn)
        print("special days recorded (2026-09-20 cancelled_meeting, 2026-12-29 pending)")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
