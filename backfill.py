"""Backfill HKJC race results for a date range or a racing season.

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

Results-only historical mode:
    python backfill.py --season 2018-2019 --results-only [--dsn ...]

A season is 1 September of the first year through 31 July of the
second year, inclusive.  Results-only mode loads calendar discovery,
raw.race and raw.race_result only; it skips sectional, dividend,
horse_info and veterinary capture.  Its completion is recorded in
ops.ingestion_state.results_status, separately from the full-pipeline
status, so it can never masquerade as a full complete day.

Usage:
    python backfill.py --start 2024-01-01 --end 2024-01-31 [--dsn ...]
    python backfill.py --start 2024-01-01 --end 2024-01-01   # one day, twice = idempotency proof
    python backfill.py --season 2018-2019 --results-only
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
    HEADERS, TIMEOUT, build_url, dest_path, download, manifest_file_path,
    record_manifest,
)
from hkjc_parse import parse_calendar  # noqa: E402
from load_samples import (  # noqa: E402
    DEFAULT_DSN, ValidationError, load_calendar, load_dividend,
    load_racing_result, load_sectional, manifest_id,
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


def parse_season(value):
    """Parse ``YYYY-YYYY`` into (1 Sep first year, 31 Jul second year).

    The years must be consecutive.  Anything else is rejected before a
    database connection or download is attempted.
    """
    match = re.fullmatch(r"(\d{4})-(\d{4})", str(value or "").strip())
    if not match:
        raise ValueError("season must use YYYY-YYYY format, e.g. 2018-2019")
    first_year, second_year = (int(part) for part in match.groups())
    if second_year != first_year + 1:
        raise ValueError(
            f"season years must be consecutive, got {first_year}-{second_year}"
        )
    return date(first_year, 9, 1), date(second_year, 7, 31)


def resolve_date_range(start_value=None, end_value=None, season_value=None):
    """Resolve CLI date arguments to an inclusive ``(start, end)`` pair."""
    if season_value:
        if start_value or end_value:
            raise ValueError("--season cannot be combined with --start/--end")
        return parse_season(season_value)
    if not start_value or not end_value:
        raise ValueError("provide either --season YYYY-YYYY or both --start and --end")
    start = date.fromisoformat(start_value)
    end = date.fromisoformat(end_value)
    if end < start:
        raise ValueError(f"--end {end} is before --start {start}")
    return start, end


# Cancellation requires explicit evidence in the page text.  A missing
# result table, a missing file or a calendar entry with no results is
# never enough on its own: those stay partial/failed and resumable.
_CANCELLATION_PATTERNS = (
    re.compile(r"(賽事|賽馬日|賽馬|會議|meeting|race meeting).{0,30}(取消|cancelled|canceled)",
               re.IGNORECASE | re.DOTALL),
    re.compile(r"(取消|cancelled|canceled).{0,30}(賽事|賽馬日|賽馬|會議|meeting|race meeting)",
               re.IGNORECASE | re.DOTALL),
    re.compile(r"第\s*\d+\s*場.{0,30}取消", re.DOTALL),
)


def has_explicit_cancellation_evidence(text):
    """True only when page text explicitly ties cancellation to racing."""
    if not text:
        return False
    # Strip tags/scripts so navigation boilerplate cannot manufacture
    # evidence by putting unrelated words near each other.
    visible = BeautifulSoup(text, "lxml").get_text(" ", strip=True)
    return any(pattern.search(visible) for pattern in _CANCELLATION_PATTERNS)


def ensure_results_only_schema(conn):
    """Ensure results-state columns exist.

    Fresh installs get them from sql/001_schema.sql (and the compose
    initdb mount of 004), so check first and skip the ALTER entirely:
    the runtime pipeline role is not the table owner and ALTER would
    fail with "must be owner" even when the columns already exist.
    Only a pre-results-only database owned by the connecting role
    takes the migration path."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_schema='ops' AND table_name='ingestion_state' "
            r"AND column_name LIKE 'results\_%' ESCAPE '\'")
        if cur.fetchone()[0] >= 9:
            return True
    migration = ROOT / "sql" / "004_results_only_backfill.sql"
    if not migration.exists():
        return False
    with conn.cursor() as cur:
        cur.execute(migration.read_text(encoding="utf-8"))
    conn.commit()
    return True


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
                    race_no=None, venue=None, sleep_seconds=None,
                    commit_manifest=False):
    """Download unless the file already exists on disk (resume).

    Returns (html_id, was_downloaded, used_playwright).
    Manifest is recorded in both cases. Requests first; Playwright
    fallback only if requests raises RuntimeError after its 3 retries.
    """
    if dest.exists() and dest.stat().st_size > 0:
        manifest = {
            "file_path": manifest_file_path(dest),
            "source_url": url,
            "sha256": hashlib.sha256(dest.read_bytes()).hexdigest(),
            "http_status": None,
            "bytes": dest.stat().st_size,
            "downloaded_at": datetime.now().isoformat(),
        }
        html_id = record_manifest(conn, source_type, manifest,
                                  race_date=race_date, race_no=race_no, venue=venue,
                                  commit=commit_manifest)
        return html_id, False, False
    try:
        manifest = download(url, dest, session=session)
    except RuntimeError:
        # requests failed 3x — Playwright fallback, once.
        if playwright_download(url, dest):
            manifest = {
                "file_path": manifest_file_path(dest),
                "source_url": url,
                "sha256": hashlib.sha256(dest.read_bytes()).hexdigest(),
                "http_status": 200,
                "bytes": dest.stat().st_size,
                "downloaded_at": datetime.now().isoformat(),
            }
            html_id = record_manifest(conn, source_type, manifest,
                                      race_date=race_date, race_no=race_no, venue=venue,
                                      commit=commit_manifest)
            time.sleep(SLEEP_SECONDS if sleep_seconds is None else sleep_seconds)
            return html_id, True, True
        raise
    html_id = record_manifest(conn, source_type, manifest,
                              race_date=race_date, race_no=race_no, venue=venue,
                              commit=commit_manifest)
    time.sleep(SLEEP_SECONDS if sleep_seconds is None else sleep_seconds)
    global _download_count
    _download_count += 1
    if _download_count % COOLDOWN_EVERY == 0 and sleep_seconds != 0:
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
                           missing, sectional_done, dividend_done, status, last_error,
                           results_status=None, results_expected=None,
                           results_completed=None, results_cancelled=None,
                           results_missing=None, results_result_rows=0,
                           results_jockey_id_null_rows=0,
                           results_trainer_id_null_rows=0,
                           results_last_error=None):
    """Upsert full-pipeline and results-only state without conflating them.

    When results_* arguments are omitted they mirror the race-result
    portion of a full run.  A full ``complete`` therefore also proves
    results complete, while a results-only complete leaves ``status``
    partial until sectional and dividend have also been loaded.
    """
    if results_status is None:
        if status == "complete":
            results_status = "complete"
        elif status == "cancelled_meeting":
            results_status = "cancelled_meeting"
        elif completed or cancelled:
            results_status = "partial"
        else:
            results_status = status
    if results_expected is None:
        results_expected = expected
    if results_completed is None:
        results_completed = completed
    if results_cancelled is None:
        results_cancelled = cancelled
    if results_missing is None:
        results_missing = missing
    if results_last_error is None:
        results_last_error = last_error
    cur.execute(
        """INSERT INTO ops.ingestion_state
               (race_date, venue, expected_races, completed_races, cancelled_races,
                missing_races, racing_result_races, sectional_done, dividend_done,
                status, last_error,
                results_status, results_expected_races, results_completed_races,
                results_cancelled_races, results_missing_races, results_result_rows,
                results_jockey_id_null_rows, results_trainer_id_null_rows,
                results_last_error, results_updated_at)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,now())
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
                 updated_at = now()""",
        (race_date, venue, expected, completed, cancelled, missing, completed,
         sectional_done, dividend_done, status, last_error,
         results_status, results_expected, results_completed, results_cancelled,
         results_missing, results_result_rows, results_jockey_id_null_rows,
         results_trainer_id_null_rows, results_last_error),
    )


def log_run(cur, run_date, step, status, rows, started, error=None):
    cur.execute(
        """INSERT INTO ops.run_log (run_date, step, status, rows_affected,
                                    error_message, started_at, finished_at)
           VALUES (%s,%s,%s,%s,%s,%s,now())""",
        (run_date, step, status, rows, error, started),
    )


def _existing_ingestion_state(cur, race_date, venue):
    cur.execute(
        """SELECT status, sectional_done, dividend_done, results_status
           FROM ops.ingestion_state WHERE race_date=%s AND venue=%s""",
        (race_date, venue),
    )
    row = cur.fetchone()
    if not row:
        return {"status": "pending", "sectional_done": False,
                "dividend_done": False, "results_status": "pending"}
    return {"status": row[0], "sectional_done": bool(row[1]),
            "dividend_done": bool(row[2]), "results_status": row[3]}


_WHOLE_MEETING_CANCELLATION_PATTERNS = (
    re.compile(r"(賽馬日|是次賽事|全日賽事|整日賽事|race meeting|meeting)"
               r".{0,30}(取消|cancelled|canceled)", re.IGNORECASE | re.DOTALL),
    re.compile(r"(取消|cancelled|canceled).{0,30}"
               r"(賽馬日|是次賽事|全日賽事|整日賽事|race meeting|meeting)",
               re.IGNORECASE | re.DOTALL),
)


def has_whole_meeting_cancellation_evidence(text):
    """True only for explicit whole-meeting cancellation wording."""
    if not text:
        return False
    visible = BeautifulSoup(text, "lxml").get_text(" ", strip=True)
    return any(p.search(visible) for p in _WHOLE_MEETING_CANCELLATION_PATTERNS)


def _append_progress(progress_path, day):
    import json as _json

    path = Path(progress_path) if progress_path else ROOT / "data" / "progress_backfill.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(_json.dumps(day, ensure_ascii=False, default=str) + "\n")


def run_day(conn, session, race_date, venue, report, results_only=False,
            downloader=None, sleep_seconds=None, progress_path=None):
    """Download + parse + load one race day in one DB transaction.

    ``results_only=True`` loads calendar-discovered race results only.
    It never downloads sectional, dividend, horse-info or veterinary
    pages, and records completion in ``results_status`` while leaving
    the full-pipeline ``status`` partial until those other parts load.

    Validation failures roll back the whole day, then a separate
    transaction records the failure in ingestion_state/run_log so the
    day remains resumable and the error is not hidden.
    """
    if isinstance(race_date, str):
        race_date = date.fromisoformat(race_date)
    d = race_date.isoformat()
    started = datetime.now()
    fetch = downloader or get_or_download
    day = {"date": d, "venue": venue, "expected": None, "method": None,
           "completed": 0, "cancelled": 0, "missing": [], "result_rows": 0,
           "sectional_rows": 0, "dividend_rows": 0, "status": "failed",
           "results_status": "failed", "results_only": bool(results_only),
           "jockey_id_null_rows": 0, "trainer_id_null_rows": 0,
           "horse_id_null_rows": 0, "error": None, "downloads": 0,
           "playwright_uses": 0}

    def fetch_page(source_type, dest, url, race_no=None):
        _html_id, downloaded, playwright = fetch(
            session, source_type, dest, url, conn,
            race_date=d, race_no=race_no, venue=venue,
            sleep_seconds=sleep_seconds, commit_manifest=False,
        )
        day["downloads"] += int(bool(downloaded))
        day["playwright_uses"] += int(bool(playwright))
        return _html_id

    try:
        with conn.cursor() as cur:
            existing = _existing_ingestion_state(cur, d, venue)
            sectional_done = existing["sectional_done"]
            dividend_done = existing["dividend_done"]

            url1 = build_url("racing_result", date=d, venue=venue, race_no=1)
            dest1 = dest_path("racing_result", date=d, venue=venue, race_no=1)
            try:
                fetch_page("racing_result", dest1, url1, race_no=1)
            except RuntimeError as exc:
                day["error"] = f"race 1 download failed: {exc}"
                day["status"] = existing["status"] if existing["status"] == "complete" else "failed"
                day["results_status"] = (
                    existing["results_status"]
                    if existing["results_status"] in ("complete", "cancelled_meeting")
                    else "failed"
                )
                update_ingestion_state(
                    cur, d, venue, None, 0, 0, 0,
                    sectional_done, dividend_done, day["status"], day["error"],
                    results_status=day["results_status"], results_expected=None,
                    results_completed=0, results_cancelled=0, results_missing=0,
                    results_last_error=day["error"],
                )
                log_run(cur, d, "download", "failed", 0, started, day["error"])
                conn.commit()
                report.append(day)
                _append_progress(progress_path, day)
                return day

            expected = count_races_from_race1(dest1)
            whole_meeting_cancelled = False
            if expected is not None:
                day["method"] = "rt_N"
            elif page_has_result_table(dest1):
                day["method"] = "probe"
                expected = 1
                for n in range(2, MAX_RACE_NO_PROBE + 1):
                    url = build_url("racing_result", date=d, venue=venue, race_no=n)
                    dest = dest_path("racing_result", date=d, venue=venue, race_no=n)
                    try:
                        fetch_page("racing_result", dest, url, race_no=n)
                    except RuntimeError as exc:
                        day["error"] = f"probe race {n} download failed: {exc}"
                        expected = None
                        break
                    if page_has_result_table(dest):
                        expected = n
                    else:
                        break
            elif has_whole_meeting_cancellation_evidence(page_text(dest1)):
                day["method"] = "explicit-cancellation"
                expected = 0
                whole_meeting_cancelled = True
            else:
                # Calendar listed the day, but race 1 has neither a
                # result table nor explicit cancellation evidence.
                # Absence is not proof of cancellation.
                day["method"] = "unverified-missing"
                day["missing"] = [1]
                day["error"] = (
                    "race 1 has no result table and no explicit cancellation "
                    "evidence; meeting status unverified, not cancelled"
                )
                day["status"] = "partial"
                day["results_status"] = "partial"
                update_ingestion_state(
                    cur, d, venue, None, 0, 0, 1,
                    sectional_done, dividend_done, "partial", day["error"],
                    results_status="partial", results_expected=None,
                    results_completed=0, results_cancelled=0, results_missing=1,
                    results_last_error=day["error"],
                )
                log_run(cur, d, "load", "failed", 0, started, day["error"])
                conn.commit()
                report.append(day)
                _append_progress(progress_path, day)
                return day
            day["expected"] = expected

            cancelled = []
            missing = []
            parsed_rows = 0
            parsed_jockey_nulls = 0
            parsed_trainer_nulls = 0
            if whole_meeting_cancelled:
                day["status"] = "cancelled_meeting"
                day["results_status"] = "cancelled_meeting"
                update_ingestion_state(
                    cur, d, venue, 0, 0, 0, 0, False, False,
                    "cancelled_meeting",
                    "explicit whole-meeting cancellation evidence on race 1 page",
                    results_status="cancelled_meeting", results_expected=0,
                    results_completed=0, results_cancelled=0, results_missing=0,
                    results_last_error=(
                        "explicit whole-meeting cancellation evidence on race 1 page"
                    ),
                )
                log_run(cur, d, "load", "success", 0, started)
                conn.commit()
                report.append(day)
                _append_progress(progress_path, day)
                return day

            if expected is None:
                # Probe download failed: expected count is unproven.
                missing = [1]
                day["missing"] = missing
                day["status"] = "partial"
                day["results_status"] = "partial"
                update_ingestion_state(
                    cur, d, venue, None, 0, 0, 1,
                    sectional_done, dividend_done, "partial", day["error"],
                    results_status="partial", results_expected=None,
                    results_completed=0, results_cancelled=0, results_missing=1,
                    results_last_error=day["error"],
                )
                log_run(cur, d, "load", "failed", 0, started, day["error"])
                conn.commit()
                report.append(day)
                _append_progress(progress_path, day)
                return day

            for n in range(1, expected + 1):
                race_id = f"{d}-{venue}-{n}"
                url = build_url("racing_result", date=d, venue=venue, race_no=n)
                dest = dest_path("racing_result", date=d, venue=venue, race_no=n)
                if n > 1:
                    try:
                        fetch_page("racing_result", dest, url, race_no=n)
                    except RuntimeError as exc:
                        missing.append(n)
                        day["error"] = (day["error"] or "") + (
                            f" race {n} download failed: {exc};"
                        )
                        insert_race_placeholder(
                            cur, race_id, d, n, venue, "unknown", None
                        )
                        continue
                if page_has_result_table(dest):
                    _races, nrows, stats = load_racing_result(
                        cur, dest,
                        expected_race_id=race_id,
                        expected_race_date=d,
                        expected_venue=venue,
                        expected_race_no=n,
                        return_stats=True,
                    )
                    if nrows == 0:
                        raise ValidationError(
                            f"{race_id}: result table present but parsed 0 rows"
                        )
                    cur.execute(
                        "SELECT count(*) FROM raw.race_result WHERE race_id=%s",
                        (race_id,),
                    )
                    db_rows = cur.fetchone()[0]
                    if db_rows != nrows:
                        raise ValidationError(
                            f"{race_id}: parsed {nrows} rows but DB has {db_rows} "
                            "after upsert; stale or missing rows require review"
                        )
                    parsed_rows += nrows
                    parsed_jockey_nulls += stats["jockey_id_null_rows"]
                    parsed_trainer_nulls += stats["trainer_id_null_rows"]
                    day["horse_id_null_rows"] += stats["horse_id_null_rows"]
                elif has_explicit_cancellation_evidence(page_text(dest)):
                    cancelled.append(n)
                    mid = manifest_id(
                        cur, "racing_result", dest,
                        race_date=d, race_no=n, venue=venue,
                    )
                    insert_race_placeholder(
                        cur, race_id, d, n, venue, "cancelled", mid
                    )
                else:
                    missing.append(n)
                    insert_race_placeholder(
                        cur, race_id, d, n, venue, "unknown", None
                    )
            day["missing"] = missing

            if not results_only:
                try:
                    url = build_url("sectional", date=d)
                    dest = dest_path("sectional", date=d)
                    fetch_page("sectional", dest, url)
                    day["sectional_rows"] = load_sectional(cur, dest)
                    sectional_done = day["sectional_rows"] > 0
                except RuntimeError as exc:
                    day["error"] = (day["error"] or "") + (
                        f" sectional download failed: {exc};"
                    )
                try:
                    url = build_url("dividend", date=d)
                    dest = dest_path("dividend", date=d)
                    fetch_page("dividend", dest, url)
                    day["dividend_rows"] = load_dividend(cur, dest)
                    dividend_done = day["dividend_rows"] > 0
                except RuntimeError as exc:
                    day["error"] = (day["error"] or "") + (
                        f" dividend download failed: {exc};"
                    )

            completed, cancelled_n, result_rows, sec_rows, div_rows = day_counts(
                cur, d, venue
            )
            if completed + cancelled_n > expected:
                raise ValidationError(
                    f"{d} {venue}: DB completed+cancelled "
                    f"{completed + cancelled_n} exceeds expected {expected}"
                )
            if result_rows != parsed_rows and not missing:
                raise ValidationError(
                    f"{d} {venue}: parsed {parsed_rows} result rows but DB "
                    f"day total is {result_rows}"
                )
            cur.execute(
                """SELECT count(*) FILTER (WHERE rr.jockey_id IS NULL),
                          count(*) FILTER (WHERE rr.trainer_id IS NULL),
                          count(*) FILTER (WHERE rr.horse_id IS NULL)
                   FROM raw.race_result rr
                   JOIN raw.race r ON r.race_id = rr.race_id
                   WHERE r.race_date=%s AND r.venue=%s""",
                (d, venue),
            )
            db_jockey_nulls, db_trainer_nulls, db_horse_nulls = cur.fetchone()
            if not missing and (
                db_jockey_nulls != parsed_jockey_nulls
                or db_trainer_nulls != parsed_trainer_nulls
                or db_horse_nulls != 0
            ):
                raise ValidationError(
                    f"{d} {venue}: ID-null reconciliation failed "
                    f"parsed jockey/trainer={parsed_jockey_nulls}/"
                    f"{parsed_trainer_nulls}, DB={db_jockey_nulls}/"
                    f"{db_trainer_nulls}, horse null={db_horse_nulls}"
                )

            day["completed"] = completed
            day["cancelled"] = cancelled_n
            day["result_rows"] = result_rows
            day["sectional_rows"] = sec_rows
            day["dividend_rows"] = div_rows
            day["jockey_id_null_rows"] = db_jockey_nulls
            day["trainer_id_null_rows"] = db_trainer_nulls
            day["horse_id_null_rows"] = db_horse_nulls
            missing_n = expected - completed - cancelled_n
            if missing_n != len(missing):
                # Download/missing placeholders are counted in missing;
                # a mismatch means DB state and this run disagree.
                raise ValidationError(
                    f"{d} {venue}: expected {expected}, completed {completed}, "
                    f"cancelled {cancelled_n}, missing list {missing} do not reconcile"
                )

            results_complete = (
                missing_n == 0 and not missing and not day["error"]
            )
            if results_complete:
                results_status = "complete"
            elif completed or cancelled_n:
                results_status = "partial"
            else:
                results_status = "failed"
            day["results_status"] = results_status

            if results_only:
                if existing["status"] == "complete":
                    status = "complete"
                elif results_status == "failed":
                    status = "failed"
                else:
                    status = "partial"
            elif missing_n == 0 and sectional_done and dividend_done and not day["error"]:
                status = "complete"
            elif day["error"] and completed == 0 and not sectional_done and not dividend_done:
                status = "failed"
            else:
                status = "partial"
            day["status"] = status

            results_error = None
            if missing:
                results_error = (
                    "missing races (no result table and no explicit "
                    f"cancellation evidence): {missing}"
                )
            if day["error"]:
                results_error = (
                    (results_error + " | ") if results_error else ""
                ) + day["error"]
            last_error = results_error
            if results_only and status != "complete":
                note = (
                    "results-only load; sectional/dividend not loaded by "
                    "this run, full status remains partial"
                )
                last_error = ((last_error + " | ") if last_error else "") + note
            day["error"] = results_error

            update_ingestion_state(
                cur, d, venue, expected, completed, cancelled_n, missing_n,
                sectional_done, dividend_done, status, last_error,
                results_status=results_status,
                results_expected=expected,
                results_completed=completed,
                results_cancelled=cancelled_n,
                results_missing=missing_n,
                results_result_rows=result_rows,
                results_jockey_id_null_rows=db_jockey_nulls,
                results_trainer_id_null_rows=db_trainer_nulls,
                results_last_error=results_error,
            )
            log_run(
                cur, d, "load",
                "success" if status != "failed" else "failed",
                result_rows + sec_rows + div_rows, started,
                last_error if status == "failed" else None,
            )
            conn.commit()
            report.append(day)
            _append_progress(progress_path, day)
            return day
    except Exception as exc:  # validation or unexpected: rollback whole day
        conn.rollback()
        day["error"] = f"{type(exc).__name__}: {exc}"
        day["status"] = "failed"
        day["results_status"] = "failed"
        try:
            with conn.cursor() as cur:
                existing = _existing_ingestion_state(cur, d, venue)
                completed, cancelled_n, result_rows, sec_rows, div_rows = day_counts(
                    cur, d, venue
                )
                expected = day["expected"]
                missing_n = (
                    max(expected - completed - cancelled_n, 0)
                    if expected is not None else len(day["missing"])
                )
                day["completed"] = completed
                day["cancelled"] = cancelled_n
                day["result_rows"] = result_rows
                day["sectional_rows"] = sec_rows
                day["dividend_rows"] = div_rows
                # Never downgrade an already-proven complete day because
                # a later revalidation attempt failed; record the error.
                status = existing["status"] if existing["status"] == "complete" else "failed"
                results_status = (
                    existing["results_status"]
                    if existing["results_status"] in ("complete", "cancelled_meeting")
                    else "failed"
                )
                day["status"] = status
                day["results_status"] = results_status
                update_ingestion_state(
                    cur, d, venue, expected, completed, cancelled_n, missing_n,
                    existing["sectional_done"], existing["dividend_done"],
                    status, day["error"],
                    results_status=results_status,
                    results_expected=expected,
                    results_completed=completed,
                    results_cancelled=cancelled_n,
                    results_missing=missing_n,
                    results_result_rows=result_rows,
                    results_last_error=day["error"],
                )
                log_run(cur, d, "load", "failed", 0, started, day["error"])
            conn.commit()
        except Exception as record_exc:  # noqa: BLE001
            conn.rollback()
            day["error"] += f"; recording failure also failed: {record_exc}"
        report.append(day)
        _append_progress(progress_path, day)
        return day
def export_parquet(conn, start, end, out_root=None, results_only=False):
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
    if results_only:
        queries = {k: queries[k] for k in ("race", "race_result")}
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


def record_special_days(conn, start=None, end=None):
    """Known 2026 cancellations / future meeting, recorded explicitly
    (not inferred from the calendar, which is amended after the fact):
    - 2026-09-20 ST: whole meeting cancelled (Tung Chee-hwa funeral).
      status='cancelled_meeting', expected_races=0, never retried.
    - 2026-12-29 HV: replacement night meeting, FUTURE (after the
      backfill end date 2026-12-10). status='pending', never missing/failed.
    """
    # Historical runs must not create or overwrite 2026 special-day
    # state outside the requested range.
    def _in_range(day):
        return start is None or end is None or start <= day <= end

    with conn.cursor() as cur:
        if _in_range(date(2026, 9, 20)):
            cur.execute(
            """INSERT INTO ops.ingestion_state
                   (race_date, venue, expected_races, completed_races, cancelled_races,
                    missing_races, racing_result_races, sectional_done, dividend_done,
                    status, last_error, results_status, results_expected_races,
                    results_last_error, results_updated_at)
               VALUES ('2026-09-20','ST',0,0,0,0,0,FALSE,FALSE,'cancelled_meeting',
                       'Whole meeting cancelled 2026-09-20 (Tung Chee-hwa funeral, HKJC news 2026-09-16); replacement 2026-12-29 HV',
                       'cancelled_meeting',0,
                       'Whole meeting cancelled 2026-09-20; replacement 2026-12-29 HV',now())
               ON CONFLICT (race_date, venue) DO UPDATE
                 SET status='cancelled_meeting', expected_races=0,
                     results_status='cancelled_meeting', results_expected_races=0,
                     last_error=EXCLUDED.last_error,
                     results_last_error=EXCLUDED.results_last_error,
                     results_updated_at=now(), updated_at=now()""")
        if _in_range(date(2026, 12, 29)):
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


def iter_months(start, end):
    """Yield (year, month) pairs covering the inclusive date range."""
    year, month = start.year, start.month
    while (year, month) <= (end.year, end.month):
        yield year, month
        month += 1
        if month == 13:
            year, month = year + 1, 1


def collect_calendar_days(conn, session, start, end, calendar_path=None,
                          downloader=None, sleep_seconds=None):
    """Load monthly calendars and return sorted race days in range."""
    fetch = downloader or get_or_download
    days = []
    for year, month in iter_months(start, end):
        if (year, month) in NO_RACE_MONTHS:
            print(f"calendar {year}-{month:02d}: no-race month (summer break), skipping")
            with conn.cursor() as cur:
                log_run(cur, date(year, month, 1), "load", "success", 0,
                        datetime.now(),
                        "no-race month (summer break): HKJC serves "
                        "September's calendar for August")
            conn.commit()
            continue
        if calendar_path and (year, month) == (start.year, start.month):
            cal_path = Path(calendar_path)
        else:
            cal_path = (ROOT / "data" / "raw_html" / "calendar" /
                        f"calendar_{year}_{month:02d}.html")
        if not (cal_path.exists() and cal_path.stat().st_size > 0):
            url = build_url("calendar", year=year, month=month)
            print(f"calendar {year}-{month:02d} missing on disk, downloading {url}")
            fetch(session, "calendar", cal_path, url, conn,
                  sleep_seconds=sleep_seconds, commit_manifest=False)
        with conn.cursor() as cur:
            loaded = load_calendar(cur, cal_path)
        conn.commit()
        print(f"calendar {cal_path.name}: {loaded} days loaded")
        calendar = parse_calendar(cal_path, str(year), f"{month:02d}")
        for _, row in calendar.iterrows():
            race_date = date.fromisoformat(row["race_date"])
            if start <= race_date <= end:
                days.append((row["race_date"], row["venue"]))
    return sorted(set(days))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", help="YYYY-MM-DD")
    ap.add_argument("--end", help="YYYY-MM-DD")
    ap.add_argument("--season", help="racing season YYYY-YYYY, e.g. 2018-2019 "
                                     "(1 Sep to 31 Jul inclusive)")
    ap.add_argument("--results-only", action="store_true",
                    help="load calendar + race + race_result only; skip "
                         "sectional, dividend, horse_info and veterinary data")
    ap.add_argument("--dsn", default=os.environ.get("HKJC_DSN", DEFAULT_DSN))
    ap.add_argument("--calendar", default=None,
                    help="calendar HTML path for the first month; default "
                         "data/raw_html/calendar/calendar_<YYYY>_<MM>.html")
    ap.add_argument("--no-parquet", action="store_true",
                    help="skip the Parquet export at the end")
    args = ap.parse_args(argv)
    try:
        start, end = resolve_date_range(args.start, args.end, args.season)
    except ValueError as exc:
        ap.error(str(exc))
    start_text, end_text = start.isoformat(), end.isoformat()
    mode = "results-only" if args.results_only else "full"
    print(f"backfill mode={mode} range={start_text}..{end_text}")
    t0 = time.time()
    conn = psycopg2.connect(args.dsn)
    session = requests.Session()
    session.headers.update(HEADERS)
    report = []
    try:
        ensure_results_only_schema(conn)
        days = collect_calendar_days(
            conn, session, start, end, calendar_path=args.calendar
        )
        print(f"race days in range: {len(days)}")
        record_special_days(conn, start, end)
        consecutive_race1_failures = 0
        for race_date, venue in days:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT status, results_status,
                              results_expected_races, results_completed_races,
                              results_cancelled_races, results_result_rows,
                              results_jockey_id_null_rows,
                              results_trainer_id_null_rows
                       FROM ops.ingestion_state
                       WHERE race_date=%s AND venue=%s""",
                    (race_date, venue),
                )
                row = cur.fetchone()
            full_status = row[0] if row else None
            results_status = row[1] if row else None
            already_done = (
                full_status in ("complete", "cancelled_meeting")
                or (args.results_only
                    and results_status in ("complete", "cancelled_meeting"))
            )
            if already_done:
                label = (
                    "full complete" if full_status == "complete"
                    else "cancelled meeting" if full_status == "cancelled_meeting"
                    else "results-only complete"
                )
                print(f"{race_date} {venue}: already {label}, skipping")
                report.append({
                    "date": race_date, "venue": venue,
                    "expected": row[2] if row else None,
                    "method": "skipped-complete",
                    "completed": row[3] if row else 0,
                    "cancelled": row[4] if row else 0,
                    "missing": [],
                    "result_rows": row[5] if row else 0,
                    "sectional_rows": 0, "dividend_rows": 0,
                    "status": full_status,
                    "results_status": results_status,
                    "results_only": bool(args.results_only),
                    "jockey_id_null_rows": row[6] if row else 0,
                    "trainer_id_null_rows": row[7] if row else 0,
                    "horse_id_null_rows": 0,
                    "error": None, "downloads": 0, "playwright_uses": 0,
                })
                continue
            print(f"--- {race_date} {venue} ---")
            run_day(conn, session, date.fromisoformat(race_date), venue, report,
                    results_only=args.results_only)
            day = report[-1]
            print(f"  expected={day['expected']} ({day['method']}) "
                  f"completed={day['completed']} cancelled={day['cancelled']} "
                  f"missing={day['missing']} results={day['result_rows']} "
                  f"sectional={day['sectional_rows']} dividend={day['dividend_rows']} "
                  f"status={day['status']} results_status={day['results_status']} "
                  f"jockey_id_null={day['jockey_id_null_rows']} "
                  f"trainer_id_null={day['trainer_id_null_rows']} "
                  f"playwright={day.get('playwright_uses', 0)}")
            if day["error"]:
                print(f"  error: {day['error']}")
            if (day["results_status"] == "failed" and day.get("error")
                    and "race 1 download failed" in day["error"]):
                consecutive_race1_failures += 1
                if consecutive_race1_failures >= 3:
                    print("ABORT: 3 consecutive days failed at race 1 "
                          "(HKJC unreachable); stopping, resume later "
                          "from ingestion_state.")
                    break
            else:
                consecutive_race1_failures = 0
    finally:
        session.close()
        conn.close()

    new_horses = None
    sample_new = []
    if not args.results_only:
        conn = psycopg2.connect(args.dsn)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT count(DISTINCT rr.horse_id)
                       FROM raw.race_result rr
                       JOIN raw.race r ON r.race_id = rr.race_id
                       WHERE r.race_date BETWEEN %s AND %s
                         AND rr.horse_id NOT IN (SELECT horse_id FROM raw.horse_info)""",
                    (start_text, end_text),
                )
                new_horses = cur.fetchone()[0]
                cur.execute(
                    """SELECT DISTINCT rr.horse_id
                       FROM raw.race_result rr
                       JOIN raw.race r ON r.race_id = rr.race_id
                       WHERE r.race_date BETWEEN %s AND %s
                         AND rr.horse_id NOT IN (SELECT horse_id FROM raw.horse_info)
                       ORDER BY 1 LIMIT 20""",
                    (start_text, end_text),
                )
                sample_new = [row[0] for row in cur.fetchall()]
        finally:
            conn.close()

    if not args.no_parquet:
        conn = psycopg2.connect(args.dsn)
        try:
            parquet = export_parquet(
                conn, start_text, end_text, results_only=args.results_only
            )
            print("Parquet export:", parquet)
            import pandas as pd

            tables = ("race_result",) if args.results_only else (
                "race_result", "dividend"
            )
            for table in tables:
                files = sorted(
                    (ROOT / "data" / "exports" / "parquet" / table).rglob("*.parquet")
                )
                if files:
                    frame = pd.read_parquet(files[0])
                    print(f"  verify {table}: "
                          f"{files[0].relative_to(ROOT)} reads back {len(frame)} rows")
        finally:
            conn.close()

    print()
    print("PER-DAY SUMMARY")
    print(f"{'date':<12} {'venue':<6} {'exp':>3} {'done':>4} {'canc':>4} "
          f"{'miss':<12} {'res':>5} {'sect':>5} {'div':>5}  status / results_status")
    for day in report:
        print(f"{day['date']:<12} {day['venue']:<6} {str(day['expected']):>3} "
              f"{day['completed']:>4} {day['cancelled']:>4} "
              f"{str(day['missing']):<12} {day['result_rows']:>5} "
              f"{day['sectional_rows']:>5} {day['dividend_rows']:>5}  "
              f"{day['status']} / {day['results_status']} ({day['method']})")
    print()
    print(f"totals: days={len(report)} "
          f"result_rows={sum(d['result_rows'] for d in report)} "
          f"sectional_rows={sum(d['sectional_rows'] for d in report)} "
          f"dividend_rows={sum(d['dividend_rows'] for d in report)} "
          f"cancelled={sum(d['cancelled'] for d in report)} "
          f"missing={sum(len(d['missing']) for d in report)} "
          f"jockey_id_null={sum(d['jockey_id_null_rows'] for d in report)} "
          f"trainer_id_null={sum(d['trainer_id_null_rows'] for d in report)}")
    if args.results_only:
        print("horse_info: skipped by results-only mode (not downloaded, not queried)")
    else:
        print(f"new horse_ids in range not yet in raw.horse_info: {new_horses} "
              f"(sample: {sample_new}) — NOT downloaded")
    print(f"elapsed: {time.time() - t0:.0f}s")
    return report
if __name__ == "__main__":
    main()
