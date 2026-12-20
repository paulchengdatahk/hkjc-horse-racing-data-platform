"""HKJC veterinary records （傷患紀錄） — production capture pipeline.

Official page (only serves the NEXT upcoming race meeting; past meetings
return 沒有相關資料 and cannot be backfilled):
    https://racing.hkjc.com/zh-hk/local/information/veterinaryrecord
        ?racedate=YYYY/MM/DD&Racecourse=ST|HV&RaceNo=N

Run BEFORE the meeting (day before / race-day morning). Each page carries
the runners' multi-year incident history; bold rows (font_wb class) are
incidents since the horse's last run.

Usage (Mac):
    source .venv/bin/activate
    python hkjc_vet_record.py --date 2026-12-16 --venue HV
    python hkjc_vet_record.py --date 2026-12-16 --venue HV --races 9
    python hkjc_vet_record.py --auto --calendar-parquet /path/racing_calendar.parquet
    # offline re-parse of saved HTML (idempotent, no network):
    python hkjc_vet_record.py --date 2026-12-13 --venue ST \
        --from-html-dir data/vet_record/raw/2026-12-13_ST

Outputs under --out-dir (default data/vet_record):
    raw/<date>_<venue>/vet_<date>_<venue>_<race>.html   raw HTML
    manifest.csv        url, sha256, http_status, fetched_at per page
    parquet/vet_record/race_date=<date>/vet_record.parquet  (Hive partitioned)
    vet_record_<date>_<venue>.csv

Database: if HKJC_DSN env var is set (or --dsn given) rows are upserted
into raw.vet_record (see sql/002_vet_record.sql). Without a DSN the
Parquet export is the durable output. Re-running the same race day is
idempotent: rows are deduplicated on
(race_date, venue, race_no, horse_id, incident_date, detail) and the
partition file is rewritten, never appended blindly.

Airflow: import capture_meeting() from a PythonOperator; it returns a
summary dict and raises on throttle/block so the task fails loudly.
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

BASE = "https://racing.hkjc.com/zh-hk/local/information/veterinaryrecord"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/131.0 Safari/537.36",
    "Accept-Language": "zh-HK,zh;q=0.9",
}
COLUMNS = ["race_date", "venue", "race_no", "horse_no", "horse_name",
           "horse_id", "incident_date", "detail", "passed_date",
           "is_reserve", "is_bold_since_last_run"]
DEDUP_KEYS = ["race_date", "venue", "race_no", "horse_id",
              "incident_date", "detail"]


class ThrottledError(RuntimeError):
    pass


def page_url(race_date, venue, race_no):
    d = pd.Timestamp(race_date).strftime("%Y/%m/%d")
    return f"{BASE}?racedate={d}&Racecourse={venue}&RaceNo={race_no}"


def fetch_page(url, sleep=4.0, retries=3, session=None):
    """GET one page politely. Returns (content_bytes, http_status).
    Raises ThrottledError on 403/429/challenge so callers stop."""
    sess = session or requests
    for attempt in range(retries):
        try:
            r = sess.get(url, headers=HEADERS, timeout=60)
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


def _dmy(s):
    m = re.match(r"(\d{2})/(\d{2})/(\d{4})", s or "")
    return f"{m.group(3)}-{m.group(2)}-{m.group(1)}" if m else None


def parse_vet_html(html, race_date, venue, race_no):
    """Parse one veterinaryrecord page. Returns (rows, has_data).
    has_data False when HKJC returns 沒有相關資料 (past / not-yet meeting)."""
    soup = BeautifulSoup(html, "lxml")
    if "沒有相關資料" in soup.get_text():
        return [], False
    rows = []
    for table in soup.find_all("table"):
        trs = table.find_all("tr")
        if not trs:
            continue
        header = [c.get_text(" ", strip=True) for c in trs[0].find_all(["td", "th"])]
        if not ("馬號" in header and "詳情" in header):
            continue
        is_reserve = False
        cur_no = cur_name = cur_id = None
        for tr in trs[1:]:
            cells = tr.find_all(["td", "th"])
            texts = [c.get_text(" ", strip=True) for c in cells]
            if not any(texts):
                continue
            if "後備" in " ".join(texts) and len(texts) <= 2:
                is_reserve = True
                continue
            bold = any("font_wb" in (c.get("class") or []) for c in cells)
            link = tr.find("a", href=re.compile(r"Horse", re.I))
            if len(texts) >= 5 and texts[0].isdigit():
                cur_no, cur_name = int(texts[0]), texts[1]
                cur_id = None
                if link:
                    m = re.search(r"([A-Z]\d{3})", link.get("href", ""))
                    cur_id = m.group(1) if m else None
                incident, detail, passed = texts[2], texts[3], texts[4]
            else:
                nonempty = [t for t in texts if t]
                if len(nonempty) >= 2 and re.match(r"\d{2}/\d{2}/\d{4}", nonempty[0]):
                    # passed_date may be empty (not yet cleared)
                    incident, detail = nonempty[0], nonempty[1]
                    passed = nonempty[2] if len(nonempty) >= 3 else ""
                else:
                    continue
            rows.append({
                "race_date": str(race_date), "venue": venue,
                "race_no": int(race_no), "horse_no": cur_no,
                "horse_name": cur_name, "horse_id": cur_id,
                "incident_date": _dmy(incident), "detail": detail,
                "passed_date": _dmy(passed), "is_reserve": is_reserve,
                "is_bold_since_last_run": bold,
            })
    return rows, True


def dedup_rows(df):
    if df.empty:
        return df.reindex(columns=COLUMNS)
    return (df.reindex(columns=COLUMNS)
              .drop_duplicates(subset=DEDUP_KEYS, keep="last")
              .sort_values(["race_no", "horse_no", "incident_date"])
              .reset_index(drop=True))


def write_parquet_partition(df, out_dir):
    """Hive-partitioned export: parquet/vet_record/race_date=<d>/vet_record.parquet.
    Partition column dropped from file body (same convention as other tables)."""
    written = []
    for race_date, part in df.groupby("race_date"):
        dest = Path(out_dir) / "parquet" / "vet_record" / f"race_date={race_date}"
        dest.mkdir(parents=True, exist_ok=True)
        path = dest / "vet_record.parquet"
        part.drop(columns=["race_date"]).to_parquet(path, index=False)
        written.append(str(path))
    return written


UPSERT_SQL = """
INSERT INTO raw.vet_record
    (race_date, venue, race_no, horse_no, horse_name, horse_id,
     incident_date, detail, detail_hash, passed_date, is_reserve,
     is_bold_since_last_run)
VALUES (%(race_date)s, %(venue)s, %(race_no)s, %(horse_no)s, %(horse_name)s,
        %(horse_id)s, %(incident_date)s, %(detail)s, %(detail_hash)s,
        %(passed_date)s, %(is_reserve)s, %(is_bold_since_last_run)s)
ON CONFLICT (race_date, venue, race_no, horse_id, incident_date, detail_hash)
DO UPDATE SET horse_no = EXCLUDED.horse_no,
              horse_name = EXCLUDED.horse_name,
              detail = EXCLUDED.detail,
              passed_date = EXCLUDED.passed_date,
              is_reserve = EXCLUDED.is_reserve,
              is_bold_since_last_run = EXCLUDED.is_bold_since_last_run,
              loaded_at = now()
"""


def detail_hash(detail):
    return hashlib.md5((detail or "").encode("utf-8")).hexdigest()


def load_postgres(df, dsn):
    """Upsert rows into raw.vet_record. Returns rows upserted."""
    import psycopg2  # local import: not needed for Parquet-only mode
    records = []
    for r in df.to_dict("records"):
        r = dict(r)
        r["detail_hash"] = detail_hash(r["detail"])
        for k in ("passed_date",):
            if pd.isna(r.get(k)):
                r[k] = None
        records.append(r)
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.executemany(UPSERT_SQL, records)
    return len(records)


def next_race_day(calendar_parquet, today=None):
    """Auto-detect next race day from racing_calendar Parquet
    (columns race_date, venue). Returns (date_str, venue) or None."""
    cal = pd.read_parquet(calendar_parquet)
    today = pd.Timestamp(today or date.today())
    cal["race_date"] = pd.to_datetime(cal["race_date"])
    future = cal[cal["race_date"] >= today].sort_values("race_date")
    if future.empty:
        return None
    row = future.iloc[0]
    return row["race_date"].strftime("%Y-%m-%d"), row["venue"]


def capture_meeting(race_date, venue, races=None, out_dir="data/vet_record",
                    sleep=4.0, dsn=None, from_html_dir=None, max_races=12):
    """Capture one meeting. races=None probes 1..max_races and stops after
    2 consecutive no-data pages. Returns summary dict."""
    out = Path(out_dir)
    raw_dir = out / "raw" / f"{race_date}_{venue}"
    raw_dir.mkdir(parents=True, exist_ok=True)
    race_nos = list(range(1, races + 1)) if races else list(range(1, max_races + 1))
    all_rows, manifest, no_data_streak, pages_ok = [], [], 0, 0
    for n in race_nos:
        url = page_url(race_date, venue, n)
        if from_html_dir:
            candidates = [Path(from_html_dir) / f"vet_{race_date}_{venue}_{n}.html",
                          Path(from_html_dir) / f"vet_{race_date}_{venue}_{n}.html"]
            path = next((p for p in candidates if p.exists()), None)
            if path is None:
                manifest.append({"url": url, "file_path": None, "sha256": None,
                                 "http_status": None, "result": "missing_html",
                                 "fetched_at": datetime.now(timezone.utc).isoformat()})
                no_data_streak += 1
                if races is None and no_data_streak >= 2:
                    break
                continue
            html, status = path.read_bytes(), None
        else:
            html, status = fetch_page(url, sleep=sleep)
            (raw_dir / f"vet_{race_date}_{venue}_{n}.html").write_bytes(html)
            time.sleep(sleep)
        rows, has = parse_vet_html(html, race_date, venue, n)
        manifest.append({
            "url": url,
            "file_path": str(raw_dir / f"vet_{race_date}_{venue}_{n}.html"),
            "sha256": hashlib.sha256(html).hexdigest(),
            "http_status": status,
            "result": f"rows={len(rows)}" if has else "no_data",
            "fetched_at": datetime.now(timezone.utc).isoformat(),
        })
        if has:
            pages_ok += 1
            all_rows.extend(rows)
            no_data_streak = 0
        else:
            no_data_streak += 1
            if races is None and no_data_streak >= 2:
                break
    df = dedup_rows(pd.DataFrame(all_rows))
    # Leakage guard: incident must predate the race.
    if not df.empty:
        bad = df[df["incident_date"] >= df["race_date"]]
        if len(bad):
            raise ValueError(f"{len(bad)} rows with incident_date >= race_date")
    out.mkdir(parents=True, exist_ok=True)
    man_path = out / "manifest.csv"
    man = pd.DataFrame(manifest)
    if man_path.exists():
        man = pd.concat([pd.read_csv(man_path), man], ignore_index=True)
        man = man.drop_duplicates(subset=["url", "sha256"], keep="last")
    man.to_csv(man_path, index=False)
    parquet_files = write_parquet_partition(df, out) if not df.empty else []
    csv_path = out / f"vet_record_{race_date}_{venue}.csv"
    df.to_csv(csv_path, index=False, encoding="utf-8-sig")
    loaded = load_postgres(df, dsn) if (dsn and not df.empty) else 0
    return {"race_date": race_date, "venue": venue, "pages_ok": pages_ok,
            "rows": len(df), "horses": int(df["horse_id"].nunique()) if not df.empty else 0,
            "bold_rows": int(df["is_bold_since_last_run"].sum()) if not df.empty else 0,
            "parquet_files": parquet_files, "csv": str(csv_path),
            "postgres_upserted": loaded}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date", help="race date YYYY-MM-DD (next meeting)")
    ap.add_argument("--venue", choices=["ST", "HV"])
    ap.add_argument("--races", type=int, help="race count; omit to probe")
    ap.add_argument("--auto", action="store_true",
                    help="auto-detect next race day from --calendar-parquet")
    ap.add_argument("--calendar-parquet")
    ap.add_argument("--out-dir", default="data/vet_record")
    ap.add_argument("--sleep", type=float, default=4.0)
    ap.add_argument("--dsn", default=os.environ.get("HKJC_DSN"),
                    help="Postgres DSN; default HKJC_DSN env var")
    ap.add_argument("--from-html-dir", help="offline: parse saved HTML, no network")
    args = ap.parse_args(argv)
    race_date, venue = args.date, args.venue
    if args.auto:
        if not args.calendar_parquet:
            ap.error("--auto needs --calendar-parquet")
        found = next_race_day(args.calendar_parquet)
        if not found:
            print("no future race day in calendar")
            return 1
        race_date, venue = found
    if not race_date or not venue:
        ap.error("--date and --venue required (or --auto)")
    summary = capture_meeting(race_date, venue, races=args.races,
                              out_dir=args.out_dir, sleep=args.sleep,
                              dsn=args.dsn, from_html_dir=args.from_html_dir)
    for k, v in summary.items():
        print(f"{k}: {v}")
    return 0 if summary["pages_ok"] else 2


if __name__ == "__main__":
    sys.exit(main())
