"""Parse HKJC HTML on disk to Parquet — NO database required.

Local-test flow: a Windows machine has
no Docker Postgres yet, so local testing must not need a database at all:

    HTML -> parse -> check completeness -> Parquet -> send back for checking
    -> only then load into Postgres (reload_from_disk.py) -> validate.py

Usage (Windows, after `pip install -r requirements.txt`):
    python parse_to_parquet.py --data-dir C:\\hkjc\\data\\raw_html --out-dir C:\\hkjc\\out
    python parse_to_parquet.py --data-dir data/raw_html --out-dir data/parquet_out

File parsing runs in parallel (multiprocessing.Pool, --workers defaults
to os.cpu_count(); --workers 1 is the original single-threaded path).
File order is preserved, so dedup and all outputs are identical either
way.

Outputs under --out-dir:
    parquet/<table>/race_date=YYYY-MM-DD/<table>.parquet   (race, race_result,
        sectional_result, dividend — partitioned by race_date, like
        backfill.export_parquet; DuckDB reads them directly)
    parquet/racing_calendar/racing_calendar.parquet        (single file)
    parquet/horse_info/horse_info.parquet                  (single file,
        horse_info has no race_date)
    summary.csv     per-day completeness (see below)
    errors.jsonl    one JSON line per file that failed to parse

Column names/types match sql/001_schema.sql (raw.* tables, minus the
source_html_id / loaded_at bookkeeping columns, which only exist once
a row is loaded into Postgres), so the Parquet is exactly what
reload_from_disk.py would load.

Proven parser behaviours reused from hkjc_parse.py (do not re-implement):
- calendar header-month check: HKJC answers August 2026 (summer break,
  no meetings) with September's calendar (header 二0二六年九月).
  parse_calendar returns 0 days with a warning on mismatch — never
  invent days from the filename.
- dividend: overseas blocks (S3 Japan, S4 UK) skipped, 騎師王/練馬師王
  rows skipped; winning_combination / dividend_raw kept VERBATIM
  (/$1.0, 退款, F, 任何組合, >) — never cleaned here.
- withdrawn horses: result code 'WV' (or blank/'---' with blank jockey)
  -> finish_position NULL, status='withdrawn', jockey_id NULL where
  there is no jockey link.
- retired horse_info: title 'Name (CODE) (已退役)' — horse ID is the
  FIRST (CODE) group; rating falls back to 最後評分; retired horses
  have no trainer / age / season-start rating (NULL is correct).
- sectional venue comes from the page header (沙田=ST, 跑馬地=HV).

A file that fails to parse is recorded in errors.jsonl and SKIPPED —
it never aborts the run. A racing-result file with no result table is
NOT a parse failure: if its text contains 取消 it is a cancelled race
(race row status='cancelled', no result rows — e.g. 2026-11-14-ST-6),
otherwise status='unknown' and the race number is listed in
summary.csv as missing.

Known special days (same as backfill.record_special_days):
- 2026-09-20 ST: whole meeting cancelled (Tung Chee-hwa funeral) ->
  summary status 'cancelled_meeting', expected 0.
- 2026-12-29 HV: replacement night meeting, FUTURE at backfill time ->
  summary status 'pending', never missing/failed.
"""
import argparse
import contextlib
import csv
import io
import json
import os
import re
import sys
from datetime import date, datetime
from multiprocessing import Pool
from pathlib import Path

import pandas as pd
from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hkjc_parse import (  # noqa: E402
    parse_calendar,
    parse_dividend,
    parse_horse_info,
    parse_racing_result,
    parse_sectional,
)

# Known special days: (race_date, venue) -> summary status.
# Recorded explicitly, not inferred — the calendar is amended after
# the fact, so a cancelled meeting looks like "no races" in the files.
SPECIAL_DAYS = {
    ("2025-09-24", "HV"): "cancelled_meeting",  # Super Typhoon Ragasa
    ("2026-09-20", "ST"): "cancelled_meeting",
    ("2026-12-29", "HV"): "pending",
}

# ---------------------------------------------------------------- helpers
def to_int(v):
    """Same rules as load_samples.to_int: '', '---', 'None' -> None."""
    if v is None:
        return None
    s = str(v).strip().replace(",", "")
    if s in ("", "---", "None"):
        return None
    try:
        return int(float(s))
    except ValueError:
        return None


def to_date(v):
    if not v:
        return None
    for fmt in ("%d/%m/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(str(v).strip(), fmt).date()
        except ValueError:
            pass
    return None


def distance_m(raw):
    m = re.search(r"(\d+)", str(raw or ""))
    return int(m.group(1)) if m else None


def count_races_from_race1(html_path):
    """Expected race count: max rt_N image on the race-1 page's racecard
    nav (same idea as backfill.count_races_from_race1 / old GCP
    find_max_race_number). None if race 1 has no rt_N images."""
    # Regex on raw text instead of a full bs4 parse: this runs once per
    # race day in the summary loop (1,463 days on the full archive) and
    # bs4 there cost minutes. Verified identical to the bs4 version on
    # 50 race-1 pages (0 mismatches), ~75x faster.
    text = Path(html_path).read_text(encoding="utf-8", errors="ignore")
    numbers = [int(x) for x in re.findall(r"rt_(\d+)\.", text)]
    return max(numbers) if numbers else None


def _write_partitioned(df, table, out_root):
    """Write df partitioned by race_date (string YYYY-MM-DD)."""
    if df.empty:
        dest = out_root / table
        dest.mkdir(parents=True, exist_ok=True)
        df.to_parquet(dest / f"{table}.parquet", index=False)
        return 0
    n = 0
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
        n += 1
    return n


def _write_single(df, table, out_root):
    dest = out_root / table
    dest.mkdir(parents=True, exist_ok=True)
    df.to_parquet(dest / f"{table}.parquet", index=False)


# ------------------------------------------------------- parallel workers
# Top-level and picklable (required by multiprocessing, esp. macOS spawn).
# Each worker takes a file path as str and returns
# (path_str, result, error, captured_stdout) where error is None on
# success or (exception_type_name, str(exception)) on failure — one bad
# file never aborts the run. Parser stdout (calendar WARNING) is
# captured and re-printed by the main process in file order, so the
# printed report is identical to the single-threaded version.
def _worker(fn, path_str):
    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            result = fn(path_str)
        return path_str, result, None, buf.getvalue()
    except Exception as exc:  # noqa: BLE001 — recorded, never fatal
        return path_str, None, (type(exc).__name__, str(exc)), buf.getvalue()


def _parse_calendar_file(path_str):
    def run(p):
        parts = Path(p).stem.split("_")[1:]  # calendar_2026_12
        return parse_calendar(Path(p), parts[0], parts[1])
    return _worker(run, path_str)


def _parse_racing_result_file(path_str):
    def run(p):
        path = Path(p)
        df, meta = parse_racing_result(path)
        # race_id / date / race_no / venue come from the filename, so they
        # are known even when the page has no result table.
        _, _, d, race_no, venue = path.stem.split("_")
        race_id = f"{d}-{venue}-{race_no}"
        out = {"race1_key": (d, venue) if int(race_no) == 1 else None,
               "race_row": None, "result_df": None, "note": None}
        if df.empty:
            text = path.read_text(encoding="utf-8", errors="ignore")
            status = "cancelled" if "取消" in text else "unknown"
            out["race_row"] = {"race_id": race_id, "race_date": d, "race_no": int(race_no),
                               "venue": venue, "race_name": None, "class": None,
                               "distance_m": None, "marks": None, "going": None,
                               "course": None, "status": status}
            out["note"] = f"  note [{race_id}] no result table in file -> status='{status}'"
            return out
        first = df.iloc[0]
        status = "completed" if (df["status"] == "completed").any() else "unknown"
        out["race_row"] = {"race_id": race_id, "race_date": d, "race_no": int(race_no),
                           "venue": venue, "race_name": first["race_name"],
                           "class": first["race_class"],
                           "distance_m": distance_m(first["distance_raw"]),
                           "marks": first["marks"], "going": first["going"],
                           "course": first["course"], "status": status}
        cols = ["race_id", "horse_id", "horse_name", "horse_source_ref", "horse_no",
                "finish_position", "status", "jockey_id", "jockey_name", "trainer_id",
                "trainer_name", "actual_weight", "horse_weight", "draw", "lbw",
                "running_position_raw", "finish_time_raw", "win_odds_raw"]
        sub = df[cols].copy()
        for c in ("horse_no", "actual_weight", "horse_weight", "draw"):
            sub[c] = sub[c].map(to_int).astype("Int64")
        out["result_df"] = sub
        return out
    return _worker(run, path_str)


def _parse_sectional_file(path_str):
    def run(p):
        date_str = Path(p).stem.split("_")[-1]  # sectional_time_2025-11-15
        return parse_sectional(Path(p), date_str)
    return _worker(run, path_str)


def _parse_dividend_file(path_str):
    def run(p):
        df, meta = parse_dividend(Path(p))
        return df
    return _worker(run, path_str)


def _parse_horse_info_file(path_str):
    def run(p):
        row = parse_horse_info(Path(p))
        if row is None:
            raise ValueError("no horseProfile table in file")
        return row
    return _worker(run, path_str)


def _parse_files(files, worker, workers, on_result):
    """Run worker over files (sorted), calling on_result in file order.

    on_result(path, result, error) with error None or
    (exception_type_name, message). Ordered imap preserves the sorted
    file order, so dedup keep=first/last matches the serial version.
    """
    def handle(item):
        path_str, result, error, captured = item
        if captured:
            print(captured, end="")
        on_result(Path(path_str), result, error)

    if workers <= 1 or len(files) <= 1:
        for p in files:
            handle(worker(str(p)))
        return
    nproc = min(workers, len(files))
    chunksize = max(1, len(files) // (nproc * 20))
    with Pool(processes=nproc) as pool:
        for item in pool.imap(worker, [str(p) for p in files], chunksize=chunksize):
            handle(item)


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--data-dir", required=True,
                    help="folder holding calendar/, racing_result/, sectional_result/, "
                         "dividend/, horse_info/ subfolders of HTML files")
    ap.add_argument("--out-dir", required=True,
                    help="output folder: parquet/, summary.csv, errors.jsonl")
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 1,
                    help="parallel file-parsing processes "
                         "(default: os.cpu_count(); 1 = single-threaded)")
    args = ap.parse_args()
    if args.workers < 1:
        ap.error("--workers must be >= 1")
    data_dir = Path(args.data_dir)
    out_dir = Path(args.out_dir)
    parquet_root = out_dir / "parquet"
    parquet_root.mkdir(parents=True, exist_ok=True)

    errors = []
    files_parsed = {"calendar": 0, "racing_result": 0, "sectional_result": 0,
                    "dividend": 0, "horse_info": 0}
    files_total = {}

    def log_error(source, path, exc):
        # exc is an exception, or (type_name, message) from a worker.
        if isinstance(exc, tuple):
            type_name, msg = exc
        else:
            type_name, msg = type(exc).__name__, str(exc)
        errors.append({"file": str(path), "source": source, "error": f"{type_name}: {msg}"})
        print(f"  ERROR [{source}] {path}: {msg}")

    # --- calendar -------------------------------------------------------
    calendar_rows = []
    cal_files = sorted((data_dir / "calendar").glob("*.html")) if (data_dir / "calendar").exists() else []
    files_total["calendar"] = len(cal_files)

    def _on_calendar(p, df, error):
        if error is not None:
            log_error("calendar", p, error)
            return
        calendar_rows.append(df)
        files_parsed["calendar"] += 1

    _parse_files(cal_files, _parse_calendar_file, args.workers, _on_calendar)
    calendar = (pd.concat(calendar_rows, ignore_index=True)
                if calendar_rows else
                pd.DataFrame(columns=["race_date", "venue", "race_count"]))
    calendar = calendar.drop_duplicates(subset=["race_date", "venue"])

    # --- racing result (+ race table) -----------------------------------
    race_rows, result_rows = [], []
    race1_files = {}  # (race_date, venue) -> race-1 file, for expected counts
    rr_files = sorted((data_dir / "racing_result").glob("*.html")) if (data_dir / "racing_result").exists() else []
    files_total["racing_result"] = len(rr_files)

    def _on_racing_result(p, out, error):
        if error is not None:
            log_error("racing_result", p, error)
            return
        files_parsed["racing_result"] += 1
        if out["race1_key"] is not None:
            race1_files[out["race1_key"]] = p
        race_rows.append(out["race_row"])
        if out["note"] is not None:
            print(out["note"])
        if out["result_df"] is not None:
            result_rows.append(out["result_df"])

    _parse_files(rr_files, _parse_racing_result_file, args.workers, _on_racing_result)
    race = (pd.DataFrame(race_rows, columns=["race_id", "race_date", "race_no", "venue",
                                             "race_name", "class", "distance_m", "marks",
                                             "going", "course", "status"])
            if race_rows else
            pd.DataFrame(columns=["race_id", "race_date", "race_no", "venue", "race_name",
                                  "class", "distance_m", "marks", "going", "course", "status"]))
    race = race.drop_duplicates(subset=["race_id"], keep="first")
    race_result = (pd.concat(result_rows, ignore_index=True)
                   if result_rows else
                   pd.DataFrame(columns=["race_id", "horse_id", "horse_name", "horse_source_ref",
                                         "horse_no", "finish_position", "status", "jockey_id",
                                         "jockey_name", "trainer_id", "trainer_name",
                                         "actual_weight", "horse_weight", "draw", "lbw",
                                         "running_position_raw", "finish_time_raw", "win_odds_raw"]))
    race_result = race_result.drop_duplicates(subset=["race_id", "horse_id"], keep="last")

    # --- sectional ------------------------------------------------------
    sect_rows = []
    sect_files = sorted((data_dir / "sectional_result").glob("*.html")) if (data_dir / "sectional_result").exists() else []
    files_total["sectional_result"] = len(sect_files)

    def _on_sectional(p, df, error):
        if error is not None:
            log_error("sectional_result", p, error)
            return
        if not df.empty:
            sect_rows.append(df)
        files_parsed["sectional_result"] += 1

    _parse_files(sect_files, _parse_sectional_file, args.workers, _on_sectional)
    sectional = (pd.concat(sect_rows, ignore_index=True) if sect_rows else pd.DataFrame())
    if not sectional.empty:
        sectional = sectional.rename(columns={"time": "finish_time_raw"})
        sectional["horse_no"] = sectional["horse_no"].map(to_int).astype("Int64")
        sectional = sectional[["race_id", "race_date", "race_no", "horse_id", "horse_name",
                               "horse_no", "finishing_order", "finish_time_raw",
                               "section_1_sec", "section_2_sec", "section_3_sec",
                               "section_4_sec", "section_5_sec", "section_6_sec"]]
        sectional = sectional.drop_duplicates(subset=["race_id", "horse_id"], keep="last")
    else:
        sectional = pd.DataFrame(columns=["race_id", "race_date", "race_no", "horse_id",
                                          "horse_name", "horse_no", "finishing_order",
                                          "finish_time_raw", "section_1_sec", "section_2_sec",
                                          "section_3_sec", "section_4_sec", "section_5_sec",
                                          "section_6_sec"])

    # --- dividend -------------------------------------------------------
    div_rows = []
    div_files = sorted((data_dir / "dividend").glob("*.html")) if (data_dir / "dividend").exists() else []
    files_total["dividend"] = len(div_files)

    def _on_dividend(p, df, error):
        if error is not None:
            log_error("dividend", p, error)
            return
        if not df.empty:
            div_rows.append(df)
        files_parsed["dividend"] += 1

    _parse_files(div_files, _parse_dividend_file, args.workers, _on_dividend)
    dividend = (pd.concat(div_rows, ignore_index=True)
                if div_rows else
                pd.DataFrame(columns=["race_date", "race_no", "race_id", "venue",
                                      "pool", "winning_combination", "dividend_raw"]))
    dividend = dividend.drop_duplicates(subset=["race_id", "pool", "winning_combination"], keep="last")
    dividend = dividend[["race_id", "race_date", "race_no", "pool",
                         "winning_combination", "dividend_raw"]]

    # --- horse info -----------------------------------------------------
    hi_rows = []
    hi_files = sorted((data_dir / "horse_info").glob("*.html")) if (data_dir / "horse_info").exists() else []
    files_total["horse_info"] = len(hi_files)

    def _on_horse_info(p, row, error):
        if error is not None:
            log_error("horse_info", p, error)
            return
        hi_rows.append(row)
        files_parsed["horse_info"] += 1

    _parse_files(hi_files, _parse_horse_info_file, args.workers, _on_horse_info)
    horse_info = (pd.DataFrame(hi_rows) if hi_rows else pd.DataFrame())
    if not horse_info.empty:
        horse_info["rating_current"] = horse_info["rating_current"].map(to_int).astype("Int64")
        horse_info["rating_season_start"] = horse_info["rating_season_start"].map(to_int).astype("Int64")
        horse_info["import_date"] = horse_info["import_date"].map(to_date)
        horse_info = horse_info[["horse_id", "horse_name", "origin_country", "age", "colour",
                                 "gender", "import_type", "owner", "trainer_name",
                                 "rating_current", "rating_season_start", "sire", "dam",
                                 "dams_sire", "import_date"]]
        horse_info = horse_info.drop_duplicates(subset=["horse_id"], keep="last")
    else:
        horse_info = pd.DataFrame(columns=["horse_id", "horse_name", "origin_country", "age",
                                           "colour", "gender", "import_type", "owner",
                                           "trainer_name", "rating_current", "rating_season_start",
                                           "sire", "dam", "dams_sire", "import_date"])

    # --- normalise race_date to dates for partitioning ------------------
    for df in (calendar, race, race_result, sectional, dividend):
        if not df.empty and "race_date" in df.columns:
            df["race_date"] = pd.to_datetime(df["race_date"]).dt.strftime("%Y-%m-%d")
    if not race.empty:
        race["race_no"] = race["race_no"].astype("Int64")
        race["distance_m"] = race["distance_m"].astype("Int64")
    if not race_result.empty:
        race_result["race_id"] = race_result["race_id"].astype(str)
    # race_result needs race_date for partitioning: join from race table.
    if not race_result.empty:
        race_result = race_result.merge(
            race[["race_id", "race_date"]], on="race_id", how="left", suffixes=("", "_r"))
        race_result = race_result[["race_id", "race_date", "horse_id", "horse_name",
                                   "horse_source_ref", "horse_no", "finish_position", "status",
                                   "jockey_id", "jockey_name", "trainer_id", "trainer_name",
                                   "actual_weight", "horse_weight", "draw", "lbw",
                                   "running_position_raw", "finish_time_raw", "win_odds_raw"]]

    # --- write Parquet --------------------------------------------------
    _write_partitioned(race, "race", parquet_root)
    _write_partitioned(race_result, "race_result", parquet_root)
    _write_partitioned(sectional, "sectional_result", parquet_root)
    _write_partitioned(dividend, "dividend", parquet_root)
    _write_single(calendar, "racing_calendar", parquet_root)
    _write_single(horse_info, "horse_info", parquet_root)

    # --- per-day summary ------------------------------------------------
    days = {}
    for _, r in calendar.iterrows():
        days[(str(r["race_date"]), str(r["venue"]))] = {"expected": None}
    for _, r in race.iterrows():
        days.setdefault((str(r["race_date"]), str(r["venue"])), {"expected": None})
    summary_rows = []
    for (d, venue) in sorted(days):
        day_race = race[(race["race_date"] == d) & (race["venue"] == venue)]
        completed = int((day_race["status"] == "completed").sum())
        cancelled = int((day_race["status"] == "cancelled").sum())
        unknown = sorted(int(n) for n in day_race.loc[day_race["status"] == "unknown", "race_no"])
        # expected: rt_N from race 1, else max race_no seen.
        expected = None
        f1 = race1_files.get((d, venue))
        if f1 is not None:
            try:
                expected = count_races_from_race1(f1)
            except Exception as exc:  # noqa: BLE001
                log_error("racing_result", f1, exc)
        if expected is None and not day_race.empty:
            expected = int(day_race["race_no"].max())
        if expected is not None:
            seen = set(int(n) for n in day_race["race_no"])
            missing = [n for n in range(1, expected + 1) if n not in seen]
        else:
            missing = unknown
        missing = [n for n in missing if n not in unknown] + unknown
        missing = sorted(set(missing))
        result_n = int(((race_result["race_date"] == d)).sum()) if not race_result.empty else 0
        sect_n = int(((sectional["race_date"] == d)).sum()) if not sectional.empty else 0
        div_n = int(((dividend["race_date"] == d)).sum()) if not dividend.empty else 0
        special = SPECIAL_DAYS.get((d, venue))
        if special:
            status = special
            if special == "cancelled_meeting":
                expected, missing = 0, []
        elif expected is not None and completed + cancelled == expected and not missing \
                and sect_n > 0 and div_n > 0:
            status = "complete"
        elif not day_race.empty or expected is not None:
            status = "partial"
        elif d > date.today().isoformat():
            # Future calendar day with no result files yet: not run yet,
            # not "no races" (e.g. 2026-12-13/16/20/23/26 in Dec 2026).
            status = "pending"
        else:
            status = "no_races"
        summary_rows.append({
            "race_date": d, "venue": venue,
            "expected_races": "" if expected is None else expected,
            "completed": completed, "cancelled": cancelled,
            "missing": ";".join(str(n) for n in missing),
            "result_rows": result_n, "sectional_rows": sect_n, "dividend_rows": div_n,
            "status": status,
        })
    summary_path = out_dir / "summary.csv"
    with open(summary_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=["race_date", "venue", "expected_races", "completed",
                                          "cancelled", "missing", "result_rows",
                                          "sectional_rows", "dividend_rows", "status"])
        w.writeheader()
        w.writerows(summary_rows)

    errors_path = out_dir / "errors.jsonl"
    with open(errors_path, "w", encoding="utf-8") as f:
        for e in errors:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")

    # --- final report ---------------------------------------------------
    n_complete = sum(1 for r in summary_rows if r["status"] == "complete")
    n_special = sum(1 for r in summary_rows if r["status"] in ("cancelled_meeting", "pending"))
    n_partial = sum(1 for r in summary_rows if r["status"] in ("partial", "no_races"))
    print()
    print(f"data-dir: {data_dir}")
    print(f"out-dir:  {out_dir}")
    print("files parsed (of total):")
    for k in ("calendar", "racing_result", "sectional_result", "dividend", "horse_info"):
        print(f"  {k}: {files_parsed[k]} / {files_total.get(k, 0)}")
    print("rows:")
    print(f"  racing_calendar: {len(calendar)}")
    print(f"  race: {len(race)}")
    print(f"  race_result: {len(race_result)}")
    print(f"  sectional_result: {len(sectional)}")
    print(f"  dividend: {len(dividend)}")
    print(f"  horse_info: {len(horse_info)}")
    print(f"days: {len(summary_rows)} total, {n_complete} complete, "
          f"{n_special} special (cancelled_meeting/pending), {n_partial} partial/no_races")
    print(f"errors: {len(errors)} (see {errors_path})")
    print(f"summary: {summary_path}")
    if errors:
        print("first errors:")
        for e in errors[:5]:
            print(f"  {e['source']} {e['file']}: {e['error']}")
    return 0 if not errors else 0  # errors are reported, not fatal


if __name__ == "__main__":
    sys.exit(main())
