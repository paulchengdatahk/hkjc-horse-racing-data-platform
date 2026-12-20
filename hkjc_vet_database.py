"""HKJC Veterinary Records Database (傷患紀錄資料庫) — standalone capture.

Official page (one page, current horses only, full incident history per horse):
    https://racing.hkjc.com/zh-hk/local/information/ovedatabase?SelDate=full

IMPORTANT — different grain from hkjc_vet_record.py:
  * vet_record (race-day page): runners of the NEXT meeting, bold = new since
    last run, unbiased forward capture. Keep collecting it.
  * vet_database (this file): every current horse's incident history.
    Retired horses disappear, so historical training on it has survivorship
    bias. Use as a current-horse feature source / cross-check, never as a
    replacement for the race-day capture, and never merge into raw.vet_record.

Usage (Mac, from project root):
    python hkjc_vet_database.py
    python hkjc_vet_database.py --from-html data/vet_database/raw/2026-12-15.html

Outputs under --out-dir (default data/vet_database):
    raw/<snapshot_date>.html                      raw HTML (audit/replay)
    parquet/vet_database/snapshot_date=<d>/vet_database.parquet
    vet_database_<snapshot_date>.csv
    manifest.csv                                  url, sha256, status, fetched_at, rows, horses

Idempotent: re-running the same day rewrites that day's partition after
deduplication on (horse_id, incident_date, detail), and upserts into
raw.vet_database (PK snapshot_date, horse_id, incident_date, detail_hash)
when a DSN is given (--dsn or HKJC_DSN env). raw.vet_database is SEPARATE
from raw.vet_record and must never be merged into it: this source has
survivorship bias (retired horses disappear), the race-day capture does
not. Each nightly snapshot is kept, so changes/retirements are auditable.
"""
import argparse
import hashlib
import os
import re
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup

URL = "https://racing.hkjc.com/zh-hk/local/information/ovedatabase?SelDate=full"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/131.0 Safari/537.36",
    "Accept-Language": "zh-HK,zh;q=0.9",
}
COLUMNS = ["snapshot_date", "horse_id", "horse_name",
           "incident_date", "detail", "passed_date"]
DEDUP_KEYS = ["horse_id", "incident_date", "detail"]
DATE_RE = re.compile(r"^(\d{2})/(\d{2})/(\d{4})$")
BRAND_RE = re.compile(r"^[A-Z]\d{3}$")

# Same DDL as sql/003_vet_database.sql, embedded so the DAG task and the
# CLI can ensure the table on volumes created before 003 existed.
DDL = """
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
"""


def detail_hash(detail):
    return hashlib.md5(detail.encode("utf-8")).hexdigest()


def ensure_table(conn):
    with conn.cursor() as cur:
        cur.execute(DDL)


def upsert_to_db(df, dsn):
    """Upsert one snapshot into raw.vet_database. Idempotent same-day:
    ON CONFLICT updates name/passed_date/loaded_at, never duplicates.
    Returns (rows_upserted, total_rows_for_snapshot)."""
    import psycopg2  # local import: not needed for Parquet-only mode
    import psycopg2.extras
    records = [{
        "snapshot_date": r.snapshot_date, "horse_id": r.horse_id,
        "horse_name": r.horse_name, "incident_date": r.incident_date,
        "detail": r.detail, "detail_hash": detail_hash(r.detail),
        "passed_date": None if pd.isna(r.passed_date) else r.passed_date,
    } for r in df.itertuples(index=False)]
    sql = """
        INSERT INTO raw.vet_database
            (snapshot_date, horse_id, horse_name, incident_date, detail,
             detail_hash, passed_date)
        VALUES (%(snapshot_date)s, %(horse_id)s, %(horse_name)s,
                %(incident_date)s, %(detail)s, %(detail_hash)s,
                %(passed_date)s)
        ON CONFLICT (snapshot_date, horse_id, incident_date, detail_hash)
        DO UPDATE SET horse_name = EXCLUDED.horse_name,
                      detail = EXCLUDED.detail,
                      passed_date = EXCLUDED.passed_date,
                      loaded_at = now()
    """
    with psycopg2.connect(dsn) as conn:
        ensure_table(conn)
        with conn.cursor() as cur:
            psycopg2.extras.execute_batch(cur, sql, records, page_size=500)
            cur.execute("SELECT count(*) FROM raw.vet_database "
                        "WHERE snapshot_date = %s", (records[0]["snapshot_date"],))
            total = cur.fetchone()[0]
    return len(records), total



class ThrottledError(RuntimeError):
    pass


def _dmy(s):
    m = DATE_RE.match((s or "").strip())
    return f"{m.group(3)}-{m.group(2)}-{m.group(1)}" if m else None


def fetch_page(url=URL, retries=3):
    """GET once, politely. Raises ThrottledError on 403/429/challenge."""
    for attempt in range(retries):
        try:
            r = requests.get(url, headers=HEADERS, timeout=60)
        except requests.RequestException:
            if attempt == retries - 1:
                raise
            time.sleep(10 * (attempt + 1))
            continue
        if r.status_code in (403, 429):
            raise ThrottledError(f"HTTP {r.status_code} for {url} — stopping")
        if r.status_code == 200:
            if b"X-AA-Challenge" in r.content or "Cookies must be enabled" in r.text:
                raise ThrottledError(f"anti-bot challenge page for {url} — stopping")
            return r.content, 200
        if attempt < retries - 1:
            time.sleep(10 * (attempt + 1))
    raise RuntimeError(f"fetch failed after {retries} attempts: {url}")


def parse_vet_database_html(html, snapshot_date):
    """Parse the ovedatabase page. Continuation rows have blank brand/name
    and belong to the horse above them. Raises on structural surprises
    (no table, orphan continuation row, unparsable incident date) so a
    HKJC layout change fails loudly instead of loading NULLs silently."""
    soup = BeautifulSoup(html, "lxml")
    rows = []
    for table in soup.find_all("table"):
        trs = table.find_all("tr")
        if not trs:
            continue
        # Header row names brand + detail; it is NOT always row 0 — the
        # live page puts a title/range row above it (verified 2026-12-16:
        # row0 title, row1 烙印編號/馬名/日期/詳情/通過日期). Scan first rows.
        header_idx = None
        for i, tr in enumerate(trs[:5]):
            joined = " ".join(c.get_text(" ", strip=True)
                              for c in tr.find_all(["td", "th"]))
            if (("烙印編號" in joined or "Brand No" in joined)
                    and ("詳情" in joined or "Details" in joined)):
                header_idx = i
                break
        if header_idx is None:
            continue
        cur_id = cur_name = None
        for tr in trs[header_idx + 1:]:
            texts = [c.get_text(" ", strip=True)
                     for c in tr.find_all(["td", "th"])]
            if len(texts) < 5 or not any(texts):
                continue
            brand, name, incident, detail, passed = texts[:5]
            if brand:
                if not BRAND_RE.match(brand):
                    continue  # not a data row (footer / spacer)
                cur_id, cur_name = brand, name
            if cur_id is None:
                raise ValueError("continuation row before any horse row")
            incident_iso = _dmy(incident)
            if incident_iso is None:
                raise ValueError(f"unparsable incident date {incident!r} "
                                 f"for {cur_id}")
            rows.append({
                "snapshot_date": str(snapshot_date),
                "horse_id": cur_id,
                "horse_name": cur_name,
                "incident_date": incident_iso,
                "detail": detail,
                # "-" / blank = not yet passed; keep NULL, never invent.
                "passed_date": _dmy(passed),
            })
    if not rows:
        raise ValueError("no veterinary database rows parsed — "
                         "page structure may have changed")
    df = (pd.DataFrame(rows, columns=COLUMNS)
          .drop_duplicates(subset=DEDUP_KEYS, keep="last")
          .sort_values(["horse_id", "incident_date"])
          .reset_index(drop=True))
    # Validator-style checks: IDs and dates must never silently go NULL
    # (the 2024-12 link-case bug is why this is explicit).
    assert df["horse_id"].notna().all(), "horse_id NULLs present"
    assert df["incident_date"].notna().all(), "incident_date NULLs present"
    assert df["detail"].str.len().gt(0).all(), "blank detail present"
    return df


def capture(out_dir="data/vet_database", from_html=None, snapshot_date=None, dsn=None):
    snapshot_date = str(snapshot_date or date.today())
    out = Path(out_dir)
    (out / "raw").mkdir(parents=True, exist_ok=True)
    if from_html:
        content = Path(from_html).read_bytes()
        status, source = None, str(from_html)
    else:
        content, status = fetch_page()
        source = URL
    html_path = out / "raw" / f"{snapshot_date}.html"
    html_path.write_bytes(content)

    df = parse_vet_database_html(content, snapshot_date)

    dest = out / "parquet" / "vet_database" / f"snapshot_date={snapshot_date}"
    dest.mkdir(parents=True, exist_ok=True)
    parquet_path = dest / "vet_database.parquet"
    df.drop(columns=["snapshot_date"]).to_parquet(parquet_path, index=False)
    csv_path = out / f"vet_database_{snapshot_date}.csv"
    df.to_csv(csv_path, index=False, encoding="utf-8-sig")

    manifest = pd.DataFrame([{
        "snapshot_date": snapshot_date, "source": source,
        "sha256": hashlib.sha256(content).hexdigest(),
        "http_status": status,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "rows": len(df), "horses": df["horse_id"].nunique(),
    }])
    manifest_path = out / "manifest.csv"
    if manifest_path.exists():
        old = pd.read_csv(manifest_path, dtype=str)
        old = old[old["snapshot_date"] != snapshot_date]
        manifest = pd.concat([old, manifest.astype(str)], ignore_index=True)
    manifest.to_csv(manifest_path, index=False, encoding="utf-8-sig")

    db_rows = None
    if dsn:
        upserted, db_rows = upsert_to_db(df, dsn)
        print(f"raw.vet_database upsert: {upserted} rows, "
              f"snapshot total {db_rows}")
    summary = {
        "db_snapshot_rows": db_rows,
        "snapshot_date": snapshot_date, "rows": len(df),
        "horses": int(df["horse_id"].nunique()),
        "incident_min": df["incident_date"].min(),
        "incident_max": df["incident_date"].max(),
        "passed_null": int(df["passed_date"].isna().sum()),
        "html": str(html_path), "parquet": str(parquet_path),
        "csv": str(csv_path),
    }
    print(summary)
    return summary


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out-dir", default="data/vet_database")
    ap.add_argument("--from-html", default=None,
                    help="re-parse saved HTML offline (idempotent)")
    ap.add_argument("--snapshot-date", default=None,
                    help="YYYY-MM-DD, default today")
    ap.add_argument("--dsn", default=os.environ.get("HKJC_DSN"),
                    help="Postgres DSN for raw.vet_database upsert; "
                         "default HKJC_DSN env var, empty = files only")
    args = ap.parse_args(argv)
    try:
        capture(args.out_dir, args.from_html, args.snapshot_date, dsn=args.dsn or None)
    except ThrottledError as e:
        print(f"STOPPED: {e}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
