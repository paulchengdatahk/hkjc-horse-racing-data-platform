"""Load parsed HKJC HTML into Postgres with validated upserts.

This module is the shared loader used by ``backfill.py``,
``reload_from_disk.py``, ``fix_unknown_races.py`` and
``hkjc_horse_info.py``.  It contains no personal paths or credentials:
the database connection comes from ``HKJC_DSN`` (or a caller-supplied
DSN), with a local-development default only.

Validation is deliberately fail-loud.  In particular, a racing-result
page is rejected before any row from that page is written when a horse
ID/name is missing, a completed runner has no jockey/trainer name, or
the page contains duplicate ``(race_id, horse_id)`` keys.  Historical
jockey/trainer IDs may be NULL when HKJC no longer links a retired
person's profile, but their names must still be present.
"""
import argparse
import hashlib
import math
import os
import re
import sys
from datetime import datetime
from pathlib import Path

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hkjc_parse import (  # noqa: E402
    parse_calendar,
    parse_dividend,
    parse_horse_info,
    parse_racing_result,
    parse_sectional,
)

ROOT = Path(__file__).resolve().parent
DEFAULT_DSN = os.environ.get(
    "HKJC_DSN", "postgresql://postgres:postgres@localhost:5432/hkjc"
)


class ValidationError(ValueError):
    """Raised when parsed source data is not safe to load."""


def _clean(value):
    """Convert pandas/NumPy missing sentinels to ``None``."""
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    # Avoid importing pandas here solely for isna(); parser frames use
    # float NaN / None for the fields loaded by this module.
    text = str(value).strip()
    if text in ("", "---", "None", "nan", "NaN", "<NA>"):
        return None
    return value.strip() if isinstance(value, str) else value


def _required_text(value):
    value = _clean(value)
    return str(value).strip() if value is not None else None


def to_int(v):
    v = _clean(v)
    if v is None:
        return None
    try:
        return int(float(str(v).replace(",", "")))
    except (TypeError, ValueError):
        return None


def to_date(v):
    v = _clean(v)
    if v is None:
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


def sha256_of(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _manifest_file_path(path):
    """Return a repo-relative path where possible, never a home path."""
    p = Path(path)
    try:
        return str(p.resolve().relative_to(ROOT))
    except ValueError:
        # Files supplied from outside the checkout are identified by
        # their canonical data-directory suffix when present; otherwise
        # only the basename is stored, so a user's home path is never
        # persisted in the manifest.
        parts = p.parts
        if "raw_html" in parts:
            return str(Path("data", *parts[parts.index("raw_html"):]))
        return p.name


def manifest_id(cur, source_type, path, race_date=None, race_no=None,
                venue=None, horse_id=None):
    """Upsert one raw-HTML manifest row and return its ``html_id``."""
    cur.execute(
        """INSERT INTO ops.raw_html_manifest
               (source_type, race_date, race_no, venue, horse_id, file_path,
                source_url, sha256, http_status, downloaded_at)
           VALUES (%s,%s,%s,%s,%s,%s,NULL,%s,NULL,now())
           ON CONFLICT (source_type, file_path) DO UPDATE
             SET race_date = EXCLUDED.race_date,
                 race_no = EXCLUDED.race_no,
                 venue = EXCLUDED.venue,
                 horse_id = EXCLUDED.horse_id,
                 sha256 = EXCLUDED.sha256,
                 downloaded_at = now()
           RETURNING html_id""",
        (source_type, race_date, race_no, venue, horse_id,
         _manifest_file_path(path), sha256_of(path)),
    )
    return cur.fetchone()[0]


def validate_racing_result_frame(df, expected_race_id=None,
                                 expected_race_date=None,
                                 expected_venue=None,
                                 expected_race_no=None):
    """Validate one parsed race before load; return reconciliation stats.

    Duplicate keys fail loudly rather than silently keeping the last
    row.  Retired jockey/trainer profile IDs may be NULL, but names are
    mandatory for completed runners.  A withdrawn runner may have no
    declared jockey, matching HKJC's source representation.
    """
    stats = {
        "rows": 0,
        "completed_rows": 0,
        "withdrawn_rows": 0,
        "horse_id_null_rows": 0,
        "jockey_id_null_rows": 0,
        "trainer_id_null_rows": 0,
    }
    if df is None or df.empty:
        return stats

    required = {
        "race_id", "race_date", "race_no", "venue", "horse_id",
        "horse_name", "status", "jockey_id", "jockey_name",
        "trainer_id", "trainer_name",
    }
    missing_columns = sorted(required - set(df.columns))
    if missing_columns:
        raise ValidationError(
            f"racing result missing columns: {', '.join(missing_columns)}"
        )

    race_ids = {_required_text(v) for v in df["race_id"]}
    race_dates = {_required_text(v) for v in df["race_date"]}
    venues = {_required_text(v) for v in df["venue"]}
    race_numbers = {to_int(v) for v in df["race_no"]}
    if len(race_ids) != 1 or None in race_ids:
        raise ValidationError(f"racing result has inconsistent race_id values: {race_ids}")
    if len(race_dates) != 1 or None in race_dates:
        raise ValidationError(f"racing result has inconsistent race_date values: {race_dates}")
    if len(venues) != 1 or venues not in ({"ST"}, {"HV"}):
        raise ValidationError(f"racing result has invalid venue values: {venues}")
    if len(race_numbers) != 1 or None in race_numbers:
        raise ValidationError(f"racing result has inconsistent race_no values: {race_numbers}")

    race_id = next(iter(race_ids))
    race_date = next(iter(race_dates))
    venue = next(iter(venues))
    race_no = next(iter(race_numbers))
    expected_id = f"{race_date}-{venue}-{race_no}"
    if race_id != expected_id:
        raise ValidationError(
            f"race_id {race_id!r} does not match date/venue/race_no {expected_id!r}"
        )
    for label, actual, expected in (
        ("race_id", race_id, expected_race_id),
        ("race_date", race_date, str(expected_race_date) if expected_race_date else None),
        ("venue", venue, expected_venue),
        ("race_no", race_no, expected_race_no),
    ):
        if expected is not None and actual != expected:
            raise ValidationError(
                f"racing result {label} {actual!r} != expected {expected!r}"
            )

    seen = set()
    duplicates = []
    errors = []
    for index, row in df.iterrows():
        horse_id = _required_text(row["horse_id"])
        horse_name = _required_text(row["horse_name"])
        jockey_id = _required_text(row["jockey_id"])
        jockey_name = _required_text(row["jockey_name"])
        trainer_id = _required_text(row["trainer_id"])
        trainer_name = _required_text(row["trainer_name"])
        status = _required_text(row["status"])

        if horse_id is None:
            stats["horse_id_null_rows"] += 1
            errors.append(f"row {index}: horse_id is required")
        if horse_name is None:
            errors.append(f"row {index}: horse_name is required")
        if status not in ("completed", "withdrawn"):
            errors.append(f"row {index}: invalid status {status!r}")
        if status == "completed":
            stats["completed_rows"] += 1
            if jockey_name is None:
                errors.append(f"row {index}: jockey_name is required for a completed runner")
            if trainer_name is None:
                errors.append(f"row {index}: trainer_name is required for a completed runner")
            if _required_text(row.get("finish_position")) is None:
                errors.append(f"row {index}: finish_position is required for a completed runner")
        elif status == "withdrawn":
            stats["withdrawn_rows"] += 1
            if trainer_name is None:
                errors.append(f"row {index}: trainer_name is required")
        if jockey_id is None:
            stats["jockey_id_null_rows"] += 1
        if trainer_id is None:
            stats["trainer_id_null_rows"] += 1
        if horse_id is not None:
            key = (race_id, horse_id)
            if key in seen:
                duplicates.append(key)
            seen.add(key)

    if duplicates:
        errors.append(f"duplicate (race_id, horse_id) keys: {sorted(set(duplicates))}")
    if errors:
        raise ValidationError(
            f"invalid racing result {race_id}: " + "; ".join(errors)
        )
    stats["rows"] = len(df)
    return stats


def load_calendar(cur, path):
    """Load one calendar HTML file; return race-day rows upserted."""
    match = re.search(r"calendar_(\d{4})_(\d{2})\.html$", Path(path).name)
    if not match:
        raise ValidationError(f"calendar filename must be calendar_YYYY_MM.html: {path}")
    year, month = match.groups()
    df = parse_calendar(path, year, month)
    if df.empty:
        return 0
    seen = set()
    for _, row in df.iterrows():
        race_date = _required_text(row["race_date"])
        venue = _required_text(row["venue"])
        if not race_date or venue not in ("ST", "HV"):
            raise ValidationError(
                f"invalid calendar row race_date={race_date!r} venue={venue!r}"
            )
        key = (race_date, venue)
        if key in seen:
            raise ValidationError(f"duplicate calendar race day: {key}")
        seen.add(key)
    mid = manifest_id(cur, "calendar", path)
    for race_date, venue in sorted(seen):
        cur.execute(
            """INSERT INTO raw.racing_calendar
                   (race_date, venue, race_count, source_html_id)
               VALUES (%s,%s,NULL,%s)
               ON CONFLICT (race_date, venue) DO UPDATE
                 SET source_html_id = EXCLUDED.source_html_id,
                     loaded_at = now()""",
            (race_date, venue, mid),
        )
    return len(seen)


def load_racing_result(cur, path, expected_race_id=None,
                       expected_race_date=None, expected_venue=None,
                       expected_race_no=None, return_stats=False):
    """Validate and upsert one race-result HTML file.

    Returns ``(races_loaded, result_rows)`` for compatibility with
    existing callers.  With ``return_stats=True`` a third dictionary
    containing ID-null and status counts is returned.
    """
    df, _meta = parse_racing_result(path)
    stats = validate_racing_result_frame(
        df,
        expected_race_id=expected_race_id,
        expected_race_date=expected_race_date,
        expected_venue=expected_venue,
        expected_race_no=expected_race_no,
    )
    if df.empty:
        return (0, 0, stats) if return_stats else (0, 0)

    first = df.iloc[0]
    race_id = _required_text(first["race_id"])
    race_date = _required_text(first["race_date"])
    race_no = to_int(first["race_no"])
    venue = _required_text(first["venue"])
    mid = manifest_id(
        cur, "racing_result", path,
        race_date=race_date, race_no=race_no, venue=venue,
    )
    status = "completed" if stats["completed_rows"] else "unknown"
    cur.execute(
        """INSERT INTO raw.race
               (race_id, race_date, race_no, venue, race_name, class,
                distance_m, marks, going, course, status, source_html_id)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (race_id) DO UPDATE
             SET race_date = EXCLUDED.race_date,
                 race_no = EXCLUDED.race_no,
                 venue = EXCLUDED.venue,
                 race_name = EXCLUDED.race_name,
                 class = EXCLUDED.class,
                 distance_m = EXCLUDED.distance_m,
                 marks = EXCLUDED.marks,
                 going = EXCLUDED.going,
                 course = EXCLUDED.course,
                 status = EXCLUDED.status,
                 source_html_id = EXCLUDED.source_html_id,
                 loaded_at = now()""",
        (race_id, race_date, race_no, venue,
         _clean(first.get("race_name")), _clean(first.get("race_class")),
         distance_m(first.get("distance_raw")), _clean(first.get("marks")),
         _clean(first.get("going")), _clean(first.get("course")), status, mid),
    )
    for _, row in df.iterrows():
        cur.execute(
            """INSERT INTO raw.race_result
                   (race_id, horse_id, horse_name, horse_source_ref, horse_no,
                    finish_position, status, jockey_id, jockey_name, trainer_id,
                    trainer_name, actual_weight, horse_weight, draw, lbw,
                    running_position_raw, finish_time_raw, win_odds_raw,
                    source_html_id)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (race_id, horse_id) DO UPDATE
                 SET horse_name = EXCLUDED.horse_name,
                     horse_source_ref = EXCLUDED.horse_source_ref,
                     horse_no = EXCLUDED.horse_no,
                     finish_position = EXCLUDED.finish_position,
                     status = EXCLUDED.status,
                     jockey_id = EXCLUDED.jockey_id,
                     jockey_name = EXCLUDED.jockey_name,
                     trainer_id = EXCLUDED.trainer_id,
                     trainer_name = EXCLUDED.trainer_name,
                     actual_weight = EXCLUDED.actual_weight,
                     horse_weight = EXCLUDED.horse_weight,
                     draw = EXCLUDED.draw,
                     lbw = EXCLUDED.lbw,
                     running_position_raw = EXCLUDED.running_position_raw,
                     finish_time_raw = EXCLUDED.finish_time_raw,
                     win_odds_raw = EXCLUDED.win_odds_raw,
                     source_html_id = EXCLUDED.source_html_id,
                     loaded_at = now()""",
            (race_id, _required_text(row["horse_id"]),
             _required_text(row["horse_name"]), _clean(row.get("horse_source_ref")),
             to_int(row.get("horse_no")), _clean(row.get("finish_position")),
             _required_text(row["status"]), _required_text(row["jockey_id"]),
             _required_text(row["jockey_name"]), _required_text(row["trainer_id"]),
             _required_text(row["trainer_name"]), to_int(row.get("actual_weight")),
             to_int(row.get("horse_weight")), to_int(row.get("draw")),
             _clean(row.get("lbw")), _clean(row.get("running_position_raw")),
             _clean(row.get("finish_time_raw")), _clean(row.get("win_odds_raw")), mid),
        )
    return (1, len(df), stats) if return_stats else (1, len(df))


def _validate_keyed_frame(df, keys, label):
    if df.empty:
        return
    missing = sorted(set(keys) - set(df.columns))
    if missing:
        raise ValidationError(f"{label} missing columns: {', '.join(missing)}")
    seen = set()
    duplicates = []
    for _, row in df.iterrows():
        key = tuple(_required_text(row[k]) for k in keys)
        if any(v is None for v in key):
            raise ValidationError(f"{label} has NULL key component: {key}")
        if key in seen:
            duplicates.append(key)
        seen.add(key)
    if duplicates:
        raise ValidationError(f"{label} duplicate keys: {sorted(set(duplicates))}")


def load_sectional(cur, path):
    match = re.search(r"(\d{4}-\d{2}-\d{2})", Path(path).stem)
    if not match:
        raise ValidationError(f"sectional filename has no ISO date: {path}")
    date_str = match.group(1)
    df = parse_sectional(path, date_str)
    if df.empty:
        return 0
    _validate_keyed_frame(df, ("race_id", "horse_id"), "sectional result")
    venues = {str(v).split("-")[3] for v in df["race_id"]
              if len(str(v).split("-")) == 5}
    if len(venues) != 1 or venues not in ({"ST"}, {"HV"}):
        raise ValidationError(f"sectional venue could not be proven: {venues}")
    venue = next(iter(venues))
    mid = manifest_id(cur, "sectional", path, race_date=date_str, venue=venue)
    for _, row in df.iterrows():
        sections = []
        for i in range(1, 7):
            value = _clean(row.get(f"section_{i}_sec"))
            sections.append(None if value is None else float(value))
        cur.execute(
            """INSERT INTO raw.sectional_result
                   (race_id, race_date, race_no, horse_id, horse_name, horse_no,
                    finishing_order, finish_time_raw,
                    section_1_sec, section_2_sec, section_3_sec,
                    section_4_sec, section_5_sec, section_6_sec, source_html_id)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (race_id, horse_id) DO UPDATE
                 SET race_date = EXCLUDED.race_date,
                     race_no = EXCLUDED.race_no,
                     horse_name = EXCLUDED.horse_name,
                     horse_no = EXCLUDED.horse_no,
                     finishing_order = EXCLUDED.finishing_order,
                     finish_time_raw = EXCLUDED.finish_time_raw,
                     section_1_sec = EXCLUDED.section_1_sec,
                     section_2_sec = EXCLUDED.section_2_sec,
                     section_3_sec = EXCLUDED.section_3_sec,
                     section_4_sec = EXCLUDED.section_4_sec,
                     section_5_sec = EXCLUDED.section_5_sec,
                     section_6_sec = EXCLUDED.section_6_sec,
                     source_html_id = EXCLUDED.source_html_id,
                     loaded_at = now()""",
            (_required_text(row["race_id"]), _required_text(row["race_date"]),
             to_int(row["race_no"]), _required_text(row["horse_id"]),
             _clean(row.get("horse_name")), to_int(row.get("horse_no")),
             _clean(row.get("finishing_order")), _clean(row.get("time")),
             *sections, mid),
        )
    cur.execute(
        """INSERT INTO ops.ingestion_state (race_date, venue, sectional_done, status)
           VALUES (%s,%s,TRUE,'partial')
           ON CONFLICT (race_date, venue) DO UPDATE
             SET sectional_done = TRUE,
                 status = CASE WHEN ops.ingestion_state.status = 'complete'
                               THEN 'complete' ELSE 'partial' END,
                 updated_at = now()""",
        (date_str, venue),
    )
    return len(df)


def load_dividend(cur, path):
    df, _meta = parse_dividend(path)
    if df.empty:
        return 0
    _validate_keyed_frame(
        df, ("race_id", "pool", "winning_combination"), "dividend"
    )
    first = df.iloc[0]
    race_date = _required_text(first["race_date"])
    venue = _required_text(first["venue"])
    if venue not in ("ST", "HV"):
        raise ValidationError(f"dividend venue could not be proven: {venue!r}")
    mid = manifest_id(cur, "dividend", path, race_date=race_date, venue=venue)
    for _, row in df.iterrows():
        cur.execute(
            """INSERT INTO raw.dividend
                   (race_id, race_date, race_no, pool, winning_combination,
                    dividend_raw, source_html_id)
               VALUES (%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (race_id, pool, winning_combination) DO UPDATE
                 SET race_date = EXCLUDED.race_date,
                     race_no = EXCLUDED.race_no,
                     dividend_raw = EXCLUDED.dividend_raw,
                     source_html_id = EXCLUDED.source_html_id,
                     loaded_at = now()""",
            (_required_text(row["race_id"]), _required_text(row["race_date"]),
             to_int(row["race_no"]), _required_text(row["pool"]),
             _required_text(row["winning_combination"]),
             _clean(row.get("dividend_raw")), mid),
        )
    cur.execute(
        """INSERT INTO ops.ingestion_state (race_date, venue, dividend_done, status)
           VALUES (%s,%s,TRUE,'partial')
           ON CONFLICT (race_date, venue) DO UPDATE
             SET dividend_done = TRUE,
                 status = CASE WHEN ops.ingestion_state.status = 'complete'
                               THEN 'complete' ELSE 'partial' END,
                 updated_at = now()""",
        (race_date, venue),
    )
    return len(df)


def load_horse_info(cur, path):
    row = parse_horse_info(path)
    if row is None:
        return 0
    horse_id = _required_text(row.get("horse_id"))
    if horse_id is None:
        raise ValidationError(f"horse_info page has no horse_id: {path}")
    mid = manifest_id(cur, "horse_info", path, horse_id=horse_id)
    cur.execute(
        """INSERT INTO raw.horse_info
               (horse_id, horse_name, origin_country, age, colour, gender,
                import_type, owner, trainer_name, rating_current,
                rating_season_start, sire, dam, dams_sire, import_date,
                source_html_id)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (horse_id) DO UPDATE
             SET horse_name = EXCLUDED.horse_name,
                 origin_country = EXCLUDED.origin_country,
                 age = EXCLUDED.age,
                 colour = EXCLUDED.colour,
                 gender = EXCLUDED.gender,
                 import_type = EXCLUDED.import_type,
                 owner = EXCLUDED.owner,
                 trainer_name = EXCLUDED.trainer_name,
                 rating_current = EXCLUDED.rating_current,
                 rating_season_start = EXCLUDED.rating_season_start,
                 sire = EXCLUDED.sire,
                 dam = EXCLUDED.dam,
                 dams_sire = EXCLUDED.dams_sire,
                 import_date = EXCLUDED.import_date,
                 last_seen_at = now(),
                 source_html_id = EXCLUDED.source_html_id""",
        (horse_id, _clean(row.get("horse_name")), _clean(row.get("origin_country")),
         to_int(row.get("age")), _clean(row.get("colour")), _clean(row.get("gender")),
         _clean(row.get("import_type")), _clean(row.get("owner")),
         _clean(row.get("trainer_name")), to_int(row.get("rating_current")),
         to_int(row.get("rating_season_start")), _clean(row.get("sire")),
         _clean(row.get("dam")), _clean(row.get("dams_sire")),
         to_date(row.get("import_date")), mid),
    )
    return 1


TABLES = [
    "ops.raw_html_manifest", "ops.ingestion_state", "ops.run_log",
    "raw.racing_calendar", "raw.race", "raw.race_result",
    "raw.sectional_result", "raw.dividend", "raw.horse_info",
]


def counts(cur):
    out = {}
    for table in TABLES:
        cur.execute(f"SELECT count(*) FROM {table}")
        out[table] = cur.fetchone()[0]
    return out


def main():
    parser = argparse.ArgumentParser(
        description="Reload HTML already under data/raw_html into Postgres."
    )
    parser.add_argument("--dsn", default=os.environ.get("HKJC_DSN", DEFAULT_DSN))
    parser.add_argument("--ddl", action="store_true",
                        help="run sql/001_schema.sql and the results-only migration first")
    args = parser.parse_args()

    conn = psycopg2.connect(args.dsn)
    try:
        with conn.cursor() as cur:
            if args.ddl:
                cur.execute((ROOT / "sql" / "001_schema.sql").read_text(encoding="utf-8"))
                migration = ROOT / "sql" / "004_results_only_backfill.sql"
                if migration.exists():
                    cur.execute(migration.read_text(encoding="utf-8"))
            data = ROOT / "data" / "raw_html"
            loaded = {
                "calendar": sum(load_calendar(cur, p)
                                for p in sorted((data / "calendar").glob("*.html"))),
                "sectional": sum(load_sectional(cur, p)
                                 for p in sorted((data / "sectional_result").glob("*.html"))),
                "dividend": sum(load_dividend(cur, p)
                                for p in sorted((data / "dividend").glob("*.html"))),
                "horse_info": sum(load_horse_info(cur, p)
                                  for p in sorted((data / "horse_info").glob("*.html"))),
            }
            races = results = 0
            for path in sorted((data / "racing_result").glob("*.html")):
                race_count, row_count = load_racing_result(cur, path)
                races += race_count
                results += row_count
            loaded["race"] = races
            loaded["race_result"] = results
            print("loaded from data/raw_html:", loaded)
            for table, count in counts(cur).items():
                print(f"  {table}: {count}")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
