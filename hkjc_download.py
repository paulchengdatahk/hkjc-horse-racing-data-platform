"""HKJC HTML downloader.

requests first, with headers, timeout, 3 retries with exponential
backoff, and a 10s sleep between requests (matching the old GCP code).
Downloaded HTML is saved under data/raw_html/<source_type>/... relative
to this file's directory (never a hard-coded Windows path) and recorded
in ops.raw_html_manifest (url, sha256, http_status, downloaded_at).

No secrets in this module. No Discord/Slack webhook anywhere.

Usage (one file at a time; do NOT mass-download in a test step):
    python hkjc_download.py --source calendar --year 2026 --month 12
"""
import argparse
import hashlib
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

BASE_URL = "https://racing.hkjc.com/racing/information/Chinese/Racing"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
    ),
    "Accept-Language": "zh-HK,zh;q=0.9",
}
TIMEOUT = 120
MAX_RETRIES = 5
SLEEP_SECONDS = 10

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data" / "raw_html"


def manifest_file_path(path):
    """Repo-relative manifest path; never persist a user's home path."""
    p = Path(path)
    try:
        return str(p.resolve().relative_to(ROOT))
    except ValueError:
        parts = p.parts
        if "raw_html" in parts:
            return str(Path("data", *parts[parts.index("raw_html"):]))
        return p.name


def build_url(source_type, **kw):
    if source_type == "calendar":
        return (f"{BASE_URL}/Fixture.aspx?CalYear={kw['year']}&CalMonth={kw['month']:02d}")
    if source_type == "racing_result":
        d = kw["date"]  # YYYY-MM-DD
        y, m, day = d.split("-")
        return (f"{BASE_URL}/LocalResults.aspx?RaceDate={y}/{m}/{day}"
                f"&Racecourse={kw['venue']}&RaceNo={kw['race_no']}")
    if source_type == "sectional":
        d = kw["date"]
        y, m, day = d.split("-")
        return f"{BASE_URL}/DisplaySectionalTime.aspx?RaceDate={day}/{m}/{y}&All=True"
    if source_type == "dividend":
        d = kw["date"]
        y, m, day = d.split("-")
        return f"{BASE_URL}/ResultsAll.aspx?RaceDate={y}/{m}/{day}"
    if source_type == "horse_info":
        return (f"https://racing.hkjc.com/racing/information/Chinese/Horse/"
                f"Horse.aspx?HorseNo={kw['horse_id']}")
    raise ValueError(f"unknown source_type: {source_type}")


def dest_path(source_type, **kw):
    if source_type == "calendar":
        return DATA_DIR / "calendar" / f"calendar_{kw['year']}_{kw['month']:02d}.html"
    if source_type == "racing_result":
        return (DATA_DIR / "racing_result" /
                f"local_result_{kw['date']}_{kw['race_no']}_{kw['venue']}.html")
    if source_type == "sectional":
        return DATA_DIR / "sectional_result" / f"sectional_time_{kw['date']}.html"
    if source_type == "dividend":
        return DATA_DIR / "dividend" / f"dividend_{kw['date']}.html"
    if source_type == "horse_info":
        return DATA_DIR / "horse_info" / f"horse_info_{kw['horse_id']}.html"
    raise ValueError(f"unknown source_type: {source_type}")


def download(url, dest, session=None):
    """GET url with retries; save bytes to dest; return manifest dict."""
    sess = session or requests.Session()
    sess.headers.update(HEADERS)
    last_error = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = sess.get(url, timeout=TIMEOUT)
            if resp.status_code != 200:
                last_error = f"HTTP {resp.status_code}"
                time.sleep(2 ** attempt)
                continue
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(resp.content)
            return {
                "file_path": manifest_file_path(dest),
                "source_url": url,
                "sha256": hashlib.sha256(resp.content).hexdigest(),
                "http_status": resp.status_code,
                "bytes": len(resp.content),
                "downloaded_at": datetime.now(timezone.utc).isoformat(),
            }
        except requests.RequestException as exc:  # timeout, connection error
            last_error = str(exc)
            time.sleep(2 ** attempt)
    raise RuntimeError(f"download failed after {MAX_RETRIES} attempts: {url}: {last_error}")


def record_manifest(conn, source_type, manifest, race_date=None, race_no=None,
                    venue=None, horse_id=None, commit=True):
    """Insert one row into ops.raw_html_manifest; returns html_id.
    conn is a psycopg2 connection (or None to skip DB recording).

    ``commit=False`` keeps the manifest row inside the caller's day
    transaction, so a validation failure rolls the whole day back
    instead of leaving manifest rows for data that was rejected.
    """
    if conn is None:
        return None
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.raw_html_manifest
                   (source_type, race_date, race_no, venue, horse_id,
                    file_path, source_url, sha256, http_status, downloaded_at)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (source_type, file_path) DO UPDATE
                 SET sha256 = EXCLUDED.sha256,
                     http_status = EXCLUDED.http_status,
                     downloaded_at = EXCLUDED.downloaded_at
               RETURNING html_id""",
            (source_type, race_date, race_no, venue, horse_id,
             manifest["file_path"], manifest["source_url"], manifest["sha256"],
             manifest["http_status"], manifest["downloaded_at"]),
        )
        html_id = cur.fetchone()[0]
    if commit:
        conn.commit()
    return html_id


def main():
    parser = argparse.ArgumentParser(description="Download one HKJC HTML file.")
    parser.add_argument("--source", required=True,
                        choices=["calendar", "racing_result", "sectional", "dividend", "horse_info"])
    parser.add_argument("--year", type=int)
    parser.add_argument("--month", type=int)
    parser.add_argument("--date")       # YYYY-MM-DD
    parser.add_argument("--venue", choices=["ST", "HV"])
    parser.add_argument("--race-no", type=int)
    parser.add_argument("--horse-id")
    parser.add_argument("--db", help="Postgres DSN, e.g. postgresql://user@host/hkjc (optional)")
    args = parser.parse_args()

    kw = {k: v for k, v in vars(args).items()
          if k in ("year", "month", "date", "venue", "race_no", "horse_id") and v is not None}
    url = build_url(args.source, **kw)
    dest = dest_path(args.source, **kw)
    print(f"GET {url}")
    manifest = download(url, dest)
    print(f"saved {manifest['file_path']} ({manifest['bytes']} bytes, sha256 {manifest['sha256'][:16]}...)")
    if args.db:
        import psycopg2
        conn = psycopg2.connect(args.db)
        html_id = record_manifest(
            conn, args.source, manifest,
            race_date=kw.get("date"), race_no=kw.get("race_no"),
            venue=kw.get("venue"), horse_id=kw.get("horse_id"))
        print(f"manifest html_id={html_id}")
        conn.close()
    time.sleep(SLEEP_SECONDS)


if __name__ == "__main__":
    main()
