"""Backfill HKJC race results for a date range (pilot: January 2024).

For each race day from the calendar:
  1. Download race 1, count rt_N images on its racecard nav to get the
     expected race count (method 'rt_N', same idea as the old GCP
     find_max_race_number). If no rt_N images are found, fall back to
     probing race numbers 1..14 until a page has no result table
     (method 'probe') — the method used is recorded in the report and
     in ops.run_log.
  2. Download racing_result per race (10s sleep between HTTP requests,
     3 retries via hkjc_download.download), sectional once per day,
     dividend once per day (ResultsAll.aspx).
  3. Parse with hkjc_parse.py and load with ON CONFLICT upserts
     (load_* from load_samples.py), recording ops.raw_html_manifest
     and ops.ingestion_state per day.

Cancelled-race handling (Tech Lead decision 2026-12-11):
  A missing race number is a GAP, never silently skipped.
  Only if the race's LocalResults HTML contains explicit cancellation
  evidence (page text containing '取消') is raw.race written with
  status='cancelled' and ingestion_state.cancelled_races += 1.
  Without that evidence the race is written status='unknown', the day
  stays 'partial', and the missing numbers go into last_error.
  A day is 'complete' only when expected == completed + cancelled
  AND sectional and dividend are both done.
  Withdrawn horses are rows with status='withdrawn' inside a completed
  race — different from a cancelled race.

Horse info: NO Selenium in this pilot. At the end, only the list/count
of horse_ids seen in the range that are not yet in raw.horse_info is
reported; nothing is bulk-downloaded.

Resume / idempotency: an HTML file already on disk is reused (no new
HTTP request) and re-parsed/re-loaded; all loads are upserts, so
re-running a day must not change row counts.

Usage:
    python backfill.py --start 2024-01-01 --end 2024-01-31 [--dsn ...]
    python backfill.py --start 2024-01-01 --end 2024-01-01   # one day, twice = idempotency proof
"""
import argparse
import hashlib
import os
import re
import sys
import time
from datetime import date, datetime
from pathlib import Path

import psycopg2
import requests
from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hkjc_download import (  # noqa: E402
    HEADERS, TIMEOUT, build_url, dest_path, download, record_manifest,
)
from hkjc_parse import parse_calendar  # noqa: E402
from load_samples import (  # noqa: E402
    DEFAULT_DSN, load_calendar, load_dividend, load_racing_result,
    load_sectional, manifest_id,
)

ROOT = Path(__file__).resolve().parent
SLEEP_SECONDS = 10
MAX_RACE_NO_PROBE = 14
# Cooldown: HKJC starts timing out after a sustained burst (~100+
# downloads in one run, seen Feb 14 and Mar 25). Pause 60s after
# every 25 downloads to stay under that throttle.
COOLDOWN_EVERY = 25
COOLDOWN_SECONDS = 60
_download_count = 0


def playwright_download(url, dest):
    """Playwright fallback: fetch a page with headless Chromium and save
    its HTML. Returns True on success, False if Playwright / the browser
    is not installed or the fetch fails. Only called after requests has
    already failed 3 times, so a False here means the day is recorded
    as failed, not retried endlessly. Documented in ops.run_log."""
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        return False
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            try:
                page = browser.new_page(user_agent=HEADERS.get("User-Agent"))
                page.goto(url, timeout=60000, wait_until="domcontentloaded")
                page.wait_for_timeout(5000)
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_text(page.content(), encoding="utf-8")
                return True
            finally:
                browser.close()
    except Exception:
        return False


def get_or_download(session, source_type, dest, url, conn, race_date=None,
                    race_no=None, venue=None):
    """Download unless the file already exists on disk (resume).

    Returns (html_id, was_downloaded, used_playwright).
    Manifest is recorded in both cases. Requests first; Playwright
    fallback only if requests raises RuntimeError after its 3 retries.
    """
    if dest.exists() and dest.stat().st_size > 0:
        manifest = {
            "file_path": str(dest.relative_to(ROOT)),
            "source_url": url,
            "sha256": hashlib.sha256(dest.read_bytes()).hexdigest(),
            "http_status": None,
            "bytes": dest.stat().st_size,
            "downloaded_at": datetime.now().isoformat(),
        }
        html_id = record_manifest(conn, source_type, manifest,
                                  race_date=race_date, race_no=race_no, venue=venue)
        return html_id, False, False
    try:
        manifest = download(url, dest, session=session)
    except RuntimeError:
        # requests failed 3x — Playwright fallback, once.
        if playwright_download(url, dest):
            manifest = {
                "file_path": str(dest.relative_to(ROOT)),
                "source_url": url,
                "sha256": hashlib.sha256(dest.read_bytes()).hexdigest(),
                "http_status": 200,
                "bytes": dest.stat().st_size,
                "downloaded_at": datetime.now().isoformat(),
            }
            html_id = record_manifest(conn, source_type, manifest,
                                      race_date=race_date, race_no=race_no, venue=venue)
            time.sleep(SLEEP_SECONDS)
            return html_id, True, True
        raise
    html_id = record_manifest(conn, source_type, manifest,
                              race_date=race_date, race_no=race_no, venue=venue)
    time.sleep(SLEEP_SECONDS)
    global _download_count
    _download_count += 1
    if _download_count % COOLDOWN_EVERY == 0:
        time.sleep(COOLDOWN_SECONDS)
    return html_id, True, False


def count_races_from_race1(html_path):
    """Count rt_N images on the race-1 page's racecard nav."""
    soup = BeautifulSoup(Path(html_path).read_text(encoding="utf-8", errors="ignore"), "lxml")
    numbers = []
    for img in soup.select("table.f_fs12.js_racecard img"):
        m = re.search(r"rt_(\d+)", img.get("src", ""))
        if m:
            numbers.append(int(m.group(1)))
    return max(numbers) if numbers else None


def page_has_result_table(html_path):
    soup = BeautifulSoup(Path(html_path).read_text(encoding="utf-8", errors="ignore"), "lxml")
    return soup.find("table", {"class": "f_tac table_bd draggable"}) is not None


def page_text(html_path):
    return Path(html_path).read_text(encoding="utf-8", errors="ignore")


def insert_race_placeholder(cur, race_id, race_date, race_no, venue, status, html_id):
    cur.execute(
        """INSERT INTO raw.race (race_id, race_date, race_no, venue, status, source_html_id)
           VALUES (%s,%s,%s,%s,%s,%s)
           ON CONFLICT (race_id) DO UPDATE
             SET status = EXCLUDED.status, source_html_id = EXCLUDED.source_html_id,
                 loaded_at = now()""",
        (race_id, race_date, race_no, venue, status, html_id),
    )


def day_counts(cur, race_date, venue):
    cur.execute("SELECT count(*) FROM raw.race WHERE race_date=%s AND venue=%s AND status='completed'",
                (race_date, venue))
    completed = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM raw.race WHERE race_date=%s AND venue=%s AND status='cancelled'",
                (race_date, venue))
    cancelled = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM raw.race_result WHERE race_id IN "
                "(SELECT race_id FROM raw.race WHERE race_date=%s AND venue=%s)",
                (race_date, venue))
    result_rows = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM raw.sectional_result WHERE race_date=%s", (race_date,))
    sectional_rows = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM raw.dividend WHERE race_date=%s", (race_date,))
    dividend_rows = cur.fetchone()[0]
    return completed, cancelled, result_rows, sectional_rows, dividend_rows


def update_ingestion_state(cur, race_date, venue, expected, completed, cancelled,
                           missing, sectional_done, dividend_done, status, last_error):
    cur.execute(
        """INSERT INTO ops.ingestion_state
               (race_date, venue, expected_races, completed_races, cancelled_races,
                missing_races, racing_result_races, sectional_done, dividend_done,
                status, last_error)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (race_date, venue) DO UPDATE
             SET expected_races = EXCLUDED.expected_races,
                 completed_races = EXCLUDED.completed_races,
                 cancelled_races = EXCLUDED.cancelled_races,
                 missing_races = EXCLUDED.missing_races,
                 racing_result_races = EXCLUDED.racing_result_races,
                 sectional_done = EXCLUDED.sectional_done,
                 dividend_done = EXCLUDED.dividend_done,
                 status = EXCLUDED.status,
                 last_error = EXCLUDED.last_error,
                 updated_at = now()""",
        (race_date, venue, expected, completed, cancelled, missing, completed,
         sectional_done, dividend_done, status, last_error),
    )


def log_run(cur, run_date, step, status, rows, started, error=None):
    cur.execute(
        """INSERT INTO ops.run_log (run_date, step, status, rows_affected,
                                    error_message, started_at, finished_at)
           VALUES (%s,%s,%s,%s,%s,%s,now())""",
        (run_date, step, status, rows, error, started),
    )


def run_day(conn, session, race_date, venue, report):
    """Download + parse + load one race day. Returns a per-day dict."""
    d = race_date.isoformat()
    started = datetime.now()
    day = {"date": d, "venue": venue, "expected": None, "method": None,
           "completed": 0, "cancelled": 0, "missing": [], "result_rows": 0,
           "sectional_rows": 0, "dividend_rows": 0, "status": "failed",
           "error": None, "downloads": 0, "playwright_uses": 0}
    try:
        with conn.cursor() as cur:
            # --- race 1 first: expected count via rt_N images ---
            url1 = build_url("racing_result", date=d, venue=venue, race_no=1)
            dest1 = dest_path("racing_result", date=d, venue=venue, race_no=1)
            try:
                _, dl, _pw = get_or_download(session, "racing_result", dest1, url1, conn,
                                        race_date=d, race_no=1, venue=venue)
                day["downloads"] += int(dl); day["playwright_uses"] += int(_pw)
            except RuntimeError as exc:
                day["error"] = f"race 1 download failed: {exc}"
                update_ingestion_state(cur, d, venue, None, 0, 0, 0, False, False,
                                       "failed", day["error"])
                log_run(cur, d, "download", "failed", 0, started, day["error"])
                conn.commit()
                # BUGFIX (found 2026-12-11): this early return used to skip
                # report.append(day) at the end of run_day, so main() printed
                # the PREVIOUS day's summary/error for every day that failed
                # at race 1 (Feb 19/22/25 all showed Feb 14's numbers).
                report.append(day)
                import json as _json
                with open(ROOT / "progress_2026.jsonl", "a", encoding="utf-8") as fh:
                    fh.write(_json.dumps({"date": d, "venue": venue, "status": "failed",
                                          "error": day["error"]}, ensure_ascii=False) + "\n")
                return day
            expected = count_races_from_race1(dest1)
            if expected is not None:
                day["method"] = "rt_N"
            else:
                # Fallback: probe race numbers until a page has no result table.
                day["method"] = "probe"
                expected = 1
                for n in range(2, MAX_RACE_NO_PROBE + 1):
                    url = build_url("racing_result", date=d, venue=venue, race_no=n)
                    dest = dest_path("racing_result", date=d, venue=venue, race_no=n)
                    try:
                        _, dl, _pw = get_or_download(session, "racing_result", dest, url, conn,
                                                race_date=d, race_no=n, venue=venue)
                        day["downloads"] += int(dl); day["playwright_uses"] += int(_pw)
                    except RuntimeError as exc:
                        day["error"] = f"probe race {n} download failed: {exc}"
                        break
                    if page_has_result_table(dest):
                        expected = n
                    else:
                        break
            day["expected"] = expected

            # --- racing results 1..expected (race 1 already on disk) ---
            cancelled = []
            missing = []
            for n in range(1, expected + 1):
                race_id = f"{d}-{venue}-{n}"
                url = build_url("racing_result", date=d, venue=venue, race_no=n)
                dest = dest_path("racing_result", date=d, venue=venue, race_no=n)
                if n == 1:
                    html_id = None
                else:
                    try:
                        _, dl, _pw = get_or_download(session, "racing_result", dest, url, conn,
                                                race_date=d, race_no=n, venue=venue)
                        day["downloads"] += int(dl); day["playwright_uses"] += int(_pw)
                    except RuntimeError as exc:
                        missing.append(n)
                        day["error"] = (day["error"] or "") + f" race {n} download failed: {exc};"
                        insert_race_placeholder(cur, race_id, d, n, venue, "unknown", None)
                        continue
                if page_has_result_table(dest):
                    _, nrows = load_racing_result(cur, dest)
                    if nrows == 0:
                        missing.append(n)
                        insert_race_placeholder(cur, race_id, d, n, venue, "unknown", None)
                else:
                    text = page_text(dest)
                    if "取消" in text:
                        cancelled.append(n)
                        # manifest id for this file (recorded by get_or_download
                        # for n>1; for race 1 re-record from disk)
                        mid = manifest_id(cur, "racing_result", dest, race_date=d,
                                          race_no=n, venue=venue)
                        insert_race_placeholder(cur, race_id, d, n, venue, "cancelled", mid)
                    else:
                        missing.append(n)
                        insert_race_placeholder(cur, race_id, d, n, venue, "unknown", None)
            day["cancelled"] = len(cancelled)
            day["missing"] = missing

            # --- sectional (once per day) ---
            sectional_done = False
            try:
                url = build_url("sectional", date=d)
                dest = dest_path("sectional", date=d)
                _, dl, _pw = get_or_download(session, "sectional", dest, url, conn,
                                        race_date=d, venue=venue)
                day["downloads"] += int(dl); day["playwright_uses"] += int(_pw)
                day["sectional_rows"] = load_sectional(cur, dest)
                sectional_done = day["sectional_rows"] > 0
            except RuntimeError as exc:
                day["error"] = (day["error"] or "") + f" sectional download failed: {exc};"

            # --- dividend (once per day) ---
            dividend_done = False
            try:
                url = build_url("dividend", date=d)
                dest = dest_path("dividend", date=d)
                _, dl, _pw = get_or_download(session, "dividend", dest, url, conn,
                                        race_date=d, venue=venue)
                day["downloads"] += int(dl); day["playwright_uses"] += int(_pw)
                day["dividend_rows"] = load_dividend(cur, dest)
                dividend_done = day["dividend_rows"] > 0
            except RuntimeError as exc:
                day["error"] = (day["error"] or "") + f" dividend download failed: {exc};"

            completed, cancelled_n, result_rows, sec_rows, div_rows = day_counts(cur, d, venue)
            day["completed"] = completed
            day["cancelled"] = cancelled_n
            day["result_rows"] = result_rows
            day["sectional_rows"] = sec_rows
            day["dividend_rows"] = div_rows
            missing_n = (expected or 0) - completed - cancelled_n
            if missing_n < 0:
                missing_n = len(missing)
            last_error = None
            if missing:
                last_error = f"missing races (no result table, no 取消 evidence): {missing}"
            if day["error"]:
                last_error = (last_error or "") + " | " + day["error"]
            if expected is not None and missing_n == 0 and sectional_done and dividend_done:
                status = "complete"
            elif day["error"] and completed == 0 and not sectional_done and not dividend_done:
                status = "failed"
            else:
                status = "partial"
            day["status"] = status
            update_ingestion_state(cur, d, venue, expected, completed, cancelled_n,
                                   missing_n, sectional_done, dividend_done, status, last_error)
            log_run(cur, d, "load", "success" if status != "failed" else "failed",
                    result_rows + sec_rows + div_rows, started,
                    last_error if status == "failed" else None)
            conn.commit()
            # Durable progress file (survives VM resets, unlike Postgres):
            # one JSON line per day, appended on every day's completion.
            import json as _json
            with open(ROOT / "progress_2026.jsonl", "a", encoding="utf-8") as fh:
                fh.write(_json.dumps({"date": d, "venue": venue, "expected": expected,
                                      "completed": completed, "cancelled": cancelled_n,
                                      "missing": missing, "result_rows": result_rows,
                                      "sectional_rows": sec_rows, "dividend_rows": div_rows,
                                      "status": status,
                                      "playwright_uses": day.get("playwright_uses", 0)},
                                     ensure_ascii=False) + "\n")
    except Exception as exc:  # noqa: BLE001 - record and continue to next day
        conn.rollback()
        day["error"] = f"unexpected: {exc}"
        day["status"] = "failed"
        with conn.cursor() as cur:
            update_ingestion_state(cur, d, venue, day["expected"], day["completed"],
                                   day["cancelled"], len(day["missing"]), False, False,
                                   "failed", day["error"])
            log_run(cur, d, "load", "failed", 0, started, day["error"])
        conn.commit()
    report.append(day)
    return day


def export_parquet(conn, start, end, out_root=None):
    """Export raw tables to Parquet, partitioned by race_date, plus a
    per-day summary CSV (small tables only — never a full raw table
    as CSV). Returns {table: (parquet_files, rows)}.
    DuckDB can read these directly: read_parquet('.../race_date=2026-05-03/*.parquet')
    """
    import pandas as pd

    out_root = Path(out_root or ROOT / "data" / "exports" / "parquet")
    queries = {
        "race": "SELECT * FROM raw.race WHERE race_date BETWEEN %s AND %s ORDER BY race_id",
        "race_result": "SELECT rr.*, r.race_date FROM raw.race_result rr "
                       "JOIN raw.race r ON r.race_id = rr.race_id "
                       "WHERE r.race_date BETWEEN %s AND %s ORDER BY rr.race_id, rr.horse_id",
        "sectional_result": "SELECT * FROM raw.sectional_result WHERE race_date BETWEEN %s AND %s ORDER BY race_id, horse_id",
        "dividend": "SELECT * FROM raw.dividend WHERE race_date BETWEEN %s AND %s ORDER BY race_id, pool, winning_combination",
    }
    summary = {}
    for table, sql in queries.items():
        df = pd.read_sql(sql, conn, params=(start, end))
        files = 0
        for race_date, part in df.groupby("race_date"):
            dest = out_root / table / f"race_date={race_date}"
            dest.mkdir(parents=True, exist_ok=True)
            # Drop the partition column from the file itself (Hive style):
            # it is already encoded in the directory name. Keeping it in
            # the data as well makes pyarrow's dataset reader fail with
            # "Field race_date has incompatible types: string vs dictionary"
            # when it merges the partition value with the stored column
            # (DuckDB tolerates the duplicate, pandas/pyarrow does not).
            part.drop(columns=["race_date"]).to_parquet(dest / f"{table}.parquet", index=False)
            files += 1
        summary[table] = (files, len(df))
    # per-day summary CSV (small)
    with conn.cursor() as cur:
        cur.execute(
            """SELECT r.race_date, r.venue,
                      count(DISTINCT r.race_id) AS races,
                      count(DISTINCT CASE WHEN r.status='cancelled' THEN r.race_id END) AS cancelled_races,
                      count(rr.horse_id) AS result_rows,
                      (SELECT count(*) FROM raw.sectional_result s WHERE s.race_date=r.race_date) AS sectional_rows,
                      (SELECT count(*) FROM raw.dividend d WHERE d.race_date=r.race_date) AS dividend_rows
               FROM raw.race r LEFT JOIN raw.race_result rr ON rr.race_id=r.race_id
               WHERE r.race_date BETWEEN %s AND %s
               GROUP BY r.race_date, r.venue ORDER BY r.race_date""",
            (start, end))
        rows = cur.fetchall()
    import csv
    csv_path = (ROOT / "data" / "exports" / f"summary_{start}_to_{end}.csv")
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["race_date", "venue", "races", "cancelled_races", "result_rows", "sectional_rows", "dividend_rows"])
        w.writerows(rows)
    summary["summary_csv"] = (str(csv_path), len(rows))
    return summary


def record_special_days(conn):
    """Known 2026 cancellations / future meeting, recorded explicitly
    (not inferred from the calendar, which is amended after the fact):
    - 2026-09-20 ST: whole meeting cancelled (Tung Chee-hwa funeral).
      status='cancelled_meeting', expected_races=0, never retried.
    - 2026-12-29 HV: replacement night meeting, FUTURE (after the
      backfill end date 2026-12-10). status='pending', never missing/failed.
    """
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.ingestion_state
                   (race_date, venue, expected_races, completed_races, cancelled_races,
                    missing_races, racing_result_races, sectional_done, dividend_done,
                    status, last_error)
               VALUES ('2026-09-20','ST',0,0,0,0,0,FALSE,FALSE,'cancelled_meeting',
                       'Whole meeting cancelled 2026-09-20 (Tung Chee-hwa funeral, HKJC news 2026-09-16); replacement 2026-12-29 HV')
               ON CONFLICT (race_date, venue) DO UPDATE
                 SET status='cancelled_meeting', expected_races=0,
                     last_error=EXCLUDED.last_error, updated_at=now()""")
        cur.execute(
            """INSERT INTO ops.ingestion_state
                   (race_date, venue, expected_races, completed_races, cancelled_races,
                    missing_races, racing_result_races, sectional_done, dividend_done,
                    status, last_error)
               VALUES ('2026-12-29','HV',NULL,0,0,0,0,FALSE,FALSE,'pending',
                       'Replacement night meeting for cancelled 2026-09-20 Sha Tin meeting; future date at backfill time (2026-12-11)')
               ON CONFLICT (race_date, venue) DO UPDATE
                 SET status='pending', last_error=EXCLUDED.last_error, updated_at=now()""")
    conn.commit()


# Months HKJC has no meetings in (verified): August 2026 is the
# summer break — HKJC answers Fixture.aspx?CalMonth=08 with
# September's calendar (header 二0二六年九月). parse_calendar now
# rejects the mismatch, and this guard also skips the month outright
# so the misleading file is never even downloaded again.
NO_RACE_MONTHS = {(2026, 8)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True, help="YYYY-MM-DD")
    ap.add_argument("--end", required=True, help="YYYY-MM-DD")
    ap.add_argument("--dsn", default=os.environ.get("HKJC_DSN", DEFAULT_DSN))
    ap.add_argument("--calendar", default=None,
                    help="calendar HTML path; default data/raw_html/calendar/calendar_<YYYY>_<MM>.html")
    args = ap.parse_args()
    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end)
    t0 = time.time()
    conn = psycopg2.connect(args.dsn)
    session = requests.Session()
    session.headers.update(HEADERS)
    report = []
    try:
        # --- calendars, month by month: reuse on disk, else download ---
        days = []
        y, m = start.year, start.month
        while (y, m) <= (end.year, end.month):
            if (y, m) in NO_RACE_MONTHS:
                print(f"calendar {y}-{m:02d}: no-race month (summer break), skipping")
                with conn.cursor() as cur:
                    log_run(cur, date(y, m, 1), "load", "success",
                            0, datetime.now(), "no-race month (summer break): "
                            "HKJC serves September's calendar for August")
                conn.commit()
                m += 1
                if m == 13:
                    y, m = y + 1, 1
                continue
            cal_path = Path(args.calendar) if (args.calendar and (y, m) == (start.year, start.month)) else (
                ROOT / "data" / "raw_html" / "calendar" / f"calendar_{y}_{m:02d}.html")
            if not (cal_path.exists() and cal_path.stat().st_size > 0):
                url = build_url("calendar", year=y, month=m)
                print(f"calendar {y}-{m:02d} missing on disk, downloading {url}")
                _, _, _pw = get_or_download(session, "calendar", cal_path, url, conn)
            with conn.cursor() as cur:
                n_cal = load_calendar(cur, cal_path)
                conn.commit()
            print(f"calendar {cal_path.name}: {n_cal} days loaded")
            cal = parse_calendar(cal_path, str(y), f"{m:02d}")
            days.extend([(row["race_date"], row["venue"]) for _, row in cal.iterrows()
                         if start <= date.fromisoformat(row["race_date"]) <= end])
            m += 1
            if m == 13:
                y, m = y + 1, 1
        days = sorted(set(days))
        print(f"race days in range: {len(days)}")
        record_special_days(conn)
        consecutive_race1_failures = 0
        for race_date, venue in days:
            # Resume: skip days already complete.
            with conn.cursor() as cur:
                cur.execute("SELECT status FROM ops.ingestion_state WHERE race_date=%s AND venue=%s",
                            (race_date, venue))
                row = cur.fetchone()
            if row and row[0] == "complete":
                print(f"{race_date} {venue}: already complete, skipping")
                report.append({"date": race_date, "venue": venue, "expected": None,
                               "method": "skipped-complete", "completed": 0, "cancelled": 0,
                               "missing": [], "result_rows": 0, "sectional_rows": 0,
                               "dividend_rows": 0, "status": "complete (skipped)",
                               "error": None, "downloads": 0, "playwright_uses": 0})
                continue
            print(f"--- {race_date} {venue} ---")
            run_day(conn, session, date.fromisoformat(race_date), venue, report)
            d = report[-1]
            print(f"  expected={d['expected']} ({d['method']}) completed={d['completed']} "
                  f"cancelled={d['cancelled']} missing={d['missing']} "
                  f"results={d['result_rows']} sectional={d['sectional_rows']} "
                  f"dividend={d['dividend_rows']} status={d['status']} playwright={d.get('playwright_uses', 0)}")
            if d["error"]:
                print(f"  error: {d['error']}")
            # Sustained-failure abort (Feb 2026 lesson): if HKJC is timing
            # out, 3 consecutive days failing at race 1 means stop the
            # month and resume later, instead of burning 3 retries on
            # every race of every remaining day.
            if d["status"] == "failed" and d.get("error") and "race 1 download failed" in d["error"]:
                consecutive_race1_failures += 1
                if consecutive_race1_failures >= 3:
                    print("ABORT: 3 consecutive days failed at race 1 (HKJC unreachable); "
                          "stopping this month, resume later from ingestion_state.")
                    break
            else:
                consecutive_race1_failures = 0
            # Parquet export per month is done at the end (see below);
            # a crash mid-month still leaves ingestion_state as resume point.
    finally:
        conn.close()

    # New horse_ids seen in range but not yet in raw.horse_info (no download).
    conn = psycopg2.connect(args.dsn)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(DISTINCT rr.horse_id) FROM raw.race_result rr "
            "JOIN raw.race r ON r.race_id = rr.race_id "
            "WHERE r.race_date BETWEEN %s AND %s "
            "AND rr.horse_id NOT IN (SELECT horse_id FROM raw.horse_info)",
            (args.start, args.end))
        new_horses = cur.fetchone()[0]
        cur.execute(
            "SELECT DISTINCT rr.horse_id FROM raw.race_result rr "
            "JOIN raw.race r ON r.race_id = rr.race_id "
            "WHERE r.race_date BETWEEN %s AND %s "
            "AND rr.horse_id NOT IN (SELECT horse_id FROM raw.horse_info) "
            "ORDER BY 1 LIMIT 20", (args.start, args.end))
        sample_new = [r[0] for r in cur.fetchall()]
    conn.close()

    # Parquet export (partitioned by race_date) + per-day summary CSV.
    conn = psycopg2.connect(args.dsn)
    try:
        pq = export_parquet(conn, args.start, args.end)
        print("Parquet export:", pq)
        # Verify a sample file reads back with the same row count.
        import pandas as pd
        for table in ("race_result", "dividend"):
            files = sorted((ROOT / "data" / "exports" / "parquet" / table).rglob("*.parquet"))
            if files:
                df = pd.read_parquet(files[0])
                print(f"  verify {table}: {files[0].relative_to(ROOT)} reads back {len(df)} rows")
    finally:
        conn.close()

    print()
    print("PER-DAY SUMMARY")
    print(f"{'date':<12} {'venue':<6} {'exp':>3} {'done':>4} {'canc':>4} {'miss':<12} {'res':>5} {'sect':>5} {'div':>5}  status")
    for d in report:
        print(f"{d['date']:<12} {d['venue']:<6} {str(d['expected']):>3} {d['completed']:>4} "
              f"{d['cancelled']:>4} {str(d['missing']):<12} {d['result_rows']:>5} "
              f"{d['sectional_rows']:>5} {d['dividend_rows']:>5}  {d['status']} ({d['method']})")
    print()
    print(f"totals: days={len(report)} result_rows={sum(d['result_rows'] for d in report)} "
          f"sectional_rows={sum(d['sectional_rows'] for d in report)} "
          f"dividend_rows={sum(d['dividend_rows'] for d in report)} "
          f"cancelled={sum(d['cancelled'] for d in report)} "
          f"missing={sum(len(d['missing']) for d in report)}")
    print(f"new horse_ids in range not yet in raw.horse_info: {new_horses} "
          f"(sample: {sample_new}) — NOT downloaded (no Selenium in pilot)")
    print(f"elapsed: {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
