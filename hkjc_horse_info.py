"""HKJC horse_info crawler — the original logic, implemented.

Rule : if a horse_id is NOT in
raw.horse_info, crawl it; if it IS already there, skip it. Long-term
this is for new horses that keep appearing — the daily job needs it,
not just the backfill. Local HTML already on disk is always reused
first (see reload_from_disk.py); this module only goes to the network
for horses with no local file.

Fetch order per horse: requests first, Playwright fallback once.
  - requests: browser headers, 120s timeout, 5 retries with
    exponential backoff (hkjc_download.download), 10s sleep between
    requests, 60s cooldown every 25 downloads — the same settings
    backfill.py proved across the 2026 backfill.
  - Playwright: only if requests fails, and only if enabled
    (env ENABLE_PLAYWRIGHT_FALLBACK, default "1"; set "0" to disable).
    Needs headless Chromium: `python -m playwright install chromium`
    in the venv (the playwright package is installed; the browser
    binary is a separate download).
  - Validation: the downloaded page must contain the horseProfile
    table AND the horse ID in the page title must match the requested
    horse_id. A page that fails validation is a failure, not a load.
  - Failure handling: record in ops.run_log (step='horse_info') and
    append to data/fail_queue/horse_info_failures.jsonl, then move on
    to the next horse. Never block the rest of the run, never crash it.

Usage:
    python hkjc_horse_info.py --limit 5            # crawl 5 missing horses
    python hkjc_horse_info.py --horse-id B385      # crawl one horse
    python hkjc_horse_info.py --dry-run            # list missing ids only
    python hkjc_horse_info.py --limit 50 --no-playwright
    HKJC_DSN=postgresql://... python hkjc_horse_info.py --limit 100
"""
import argparse
import json
import os
import sys
import time
from datetime import date, datetime
from pathlib import Path

import psycopg2
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hkjc_download import HEADERS, build_url, dest_path, download, record_manifest  # noqa: E402
from hkjc_parse import parse_horse_info  # noqa: E402
from load_samples import DEFAULT_DSN, load_horse_info, manifest_id  # noqa: E402

ROOT = Path(__file__).resolve().parent
FAIL_QUEUE = ROOT / "data" / "fail_queue" / "horse_info_failures.jsonl"

SLEEP_SECONDS = 10
COOLDOWN_EVERY = 25
COOLDOWN_SECONDS = 60


def playwright_enabled():
    return os.environ.get("ENABLE_PLAYWRIGHT_FALLBACK", "1") != "0"


def _playwright_download(url, dest):
    """Fetch a page with headless Chromium and save its HTML.

    Mirrors backfill.py's playwright_download. Returns True on success,
    False if Playwright / the browser is not installed or the fetch
    fails. Never raises.
    """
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


def validate_horse_info_file(path, horse_id):
    """True if the file is a horse_info page for exactly this horse.

    Requires the horseProfile table AND the title horse ID to match
    the requested one (parse_horse_info returns None without the
    table, and horse_id from the title otherwise).
    """
    row = parse_horse_info(path)
    return row is not None and row.get("horse_id") == horse_id


def record_failure(conn, horse_id, error):
    """Log a failed horse to ops.run_log and the fail-queue file."""
    entry = {"horse_id": horse_id, "error": str(error),
             "at": datetime.now().isoformat()}
    FAIL_QUEUE.parent.mkdir(parents=True, exist_ok=True)
    with open(FAIL_QUEUE, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    if conn is not None:
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO ops.run_log (run_date, step, status, rows_affected,
                                            error_message, started_at, finished_at)
                   VALUES (%s,'horse_info','failed',0,%s,now(),now())""",
                (date.today(), f"{horse_id}: {error}"),
            )
        conn.commit()


def fetch_horse_info(horse_id, session, conn, download_count=0):
    """Download one horse_info page (requests, Playwright fallback).

    Returns (status, detail) where status is 'downloaded',
    'playwright', or 'failed'. On success the HTML is on disk, the
    manifest is recorded, and the file passed validation. On failure
    the failure is recorded and the caller should move on.
    Caller is responsible for the 10s sleep / cooldown pacing via
    download_count (see crawl_missing); this function does not sleep.
    """
    url = build_url("horse_info", horse_id=horse_id)
    dest = dest_path("horse_info", horse_id=horse_id)
    try:
        manifest = download(url, dest, session=session)
    except RuntimeError as exc:
        if playwright_enabled() and _playwright_download(url, dest):
            if not validate_horse_info_file(dest, horse_id):
                record_failure(conn, horse_id,
                               f"Playwright page failed validation (no horseProfile table or ID mismatch)")
                return "failed", "playwright validation failed"
            import hashlib
            manifest = {
                "file_path": str(dest.relative_to(ROOT)),
                "source_url": url,
                "sha256": hashlib.sha256(dest.read_bytes()).hexdigest(),
                "http_status": 200,
                "bytes": dest.stat().st_size,
                "downloaded_at": datetime.now().isoformat(),
            }
            record_manifest(conn, "horse_info", manifest, horse_id=horse_id)
            return "playwright", manifest["file_path"]
        record_failure(conn, horse_id, f"requests failed: {exc}")
        return "failed", str(exc)
    if not validate_horse_info_file(dest, horse_id):
        record_failure(conn, horse_id,
                       "requests page failed validation (no horseProfile table or ID mismatch)")
        return "failed", "validation failed"
    record_manifest(conn, "horse_info", manifest, horse_id=horse_id)
    return "downloaded", manifest["file_path"]


def missing_horse_ids(conn):
    """Distinct horse_ids in race results not yet in raw.horse_info."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT rr.horse_id FROM raw.race_result rr "
            "WHERE rr.horse_id NOT IN (SELECT horse_id FROM raw.horse_info) "
            "ORDER BY 1")
        return [r[0] for r in cur.fetchall()]


def in_horse_info(conn, horse_id):
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM raw.horse_info WHERE horse_id=%s", (horse_id,))
        return cur.fetchone() is not None


def load_from_disk(conn, horse_id):
    """Parse + load a horse_info file already on disk. Returns rows (0/1)."""
    dest = dest_path("horse_info", horse_id=horse_id)
    if not (dest.exists() and dest.stat().st_size > 0):
        return 0
    if not validate_horse_info_file(dest, horse_id):
        return 0
    with conn.cursor() as cur:
        n = load_horse_info(cur, dest)
    conn.commit()
    return n


def crawl_missing(conn, horse_ids, session=None):
    """Crawl the given horse_ids (only if not in DB).

    Skips IDs already in raw.horse_info and loads from disk when a
    valid local file exists. Returns a per-batch report dict.
    """
    session = session or requests.Session()
    session.headers.update(HEADERS)
    report = {"attempted": 0, "downloaded": 0, "playwright": 0,
              "from_disk": 0, "already_had": 0, "failed": [],
              "loaded": 0}
    downloads = 0
    for horse_id in horse_ids:
        if in_horse_info(conn, horse_id):
            report["already_had"] += 1
            continue
        report["attempted"] += 1
        # Valid local file? Load it, no network needed.
        if load_from_disk(conn, horse_id):
            report["from_disk"] += 1
            report["loaded"] += 1
            continue
        status, detail = fetch_horse_info(horse_id, session, conn, downloads)
        if status == "failed":
            report["failed"].append({"horse_id": horse_id, "error": detail})
            continue
        downloads += 1
        if status == "playwright":
            report["playwright"] += 1
        else:
            report["downloaded"] += 1
        if load_from_disk(conn, horse_id):
            report["loaded"] += 1
        else:
            report["failed"].append({"horse_id": horse_id,
                                     "error": "downloaded but load returned 0"})
        time.sleep(SLEEP_SECONDS)
        if downloads % COOLDOWN_EVERY == 0:
            time.sleep(COOLDOWN_SECONDS)
    return report


def main():
    ap = argparse.ArgumentParser(description="Crawl missing HKJC horse_info pages.")
    ap.add_argument("--dsn", default=os.environ.get("HKJC_DSN", DEFAULT_DSN))
    ap.add_argument("--limit", type=int, default=None,
                    help="max horses to crawl (default: all missing)")
    ap.add_argument("--horse-id", default=None, help="crawl a single horse_id")
    ap.add_argument("--dry-run", action="store_true", help="list missing ids only")
    ap.add_argument("--no-playwright", action="store_true",
                    help="disable the Playwright fallback")
    args = ap.parse_args()
    if args.no_playwright:
        os.environ["ENABLE_PLAYWRIGHT_FALLBACK"] = "0"
    conn = psycopg2.connect(args.dsn)
    try:
        if args.horse_id:
            ids = [args.horse_id]
        else:
            ids = missing_horse_ids(conn)
        print(f"missing horse_ids in raw.horse_info: {len(ids)}")
        if args.dry_run:
            print("\n".join(ids[:50]))
            if len(ids) > 50:
                print(f"... and {len(ids) - 50} more")
            return
        if args.limit is not None:
            ids = ids[:args.limit]
        t0 = time.time()
        report = crawl_missing(conn, ids)
        report["elapsed_seconds"] = round(time.time() - t0, 1)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM raw.horse_info")
            print(f"raw.horse_info now: {cur.fetchone()[0]} rows")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
