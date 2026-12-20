"""HKJC daily pipeline DAG — calendar-driven, by design.

Every night at 23:30 HKT (after the day's racing):
  1. check_calendar — is today a race day? If not, exit cleanly (success,
     nothing downstream runs). A whole-meeting cancellation
     (e.g. 2026-09-20) also exits cleanly, it is not a failure.
  2. fetch_and_load — take the expected race count from race 1 (rt_N),
     download racing_result / sectional / dividend for exactly that many
     races (requests first, Playwright fallback — reused from
     backfill.py, not rewritten), parse and load with upserts.
     A missing race with no cancellation evidence leaves the day
     partial and FAILS the task loudly — never silently skipped.
  3. validate — validate.py against the warehouse (exit code decides).
  4. export_parquet — Parquet snapshot partitioned by race_date + a
     per-day summary CSV (never a full raw table as CSV).
  5. dbt_run / dbt_test — staging + mart, with tests.
  0. update_calendar — fetch this month + next month fixture calendar
     and upsert raw.racing_calendar, so future race days are known
     without manual loading. Runs first; check_calendar and
     capture_vet_records use trigger_rule=all_done so a calendar
     fetch failure never blocks tonight's race/vet work.
  6. capture_vet_records — runs EVERY night in parallel (not gated by
     check_calendar): the HKJC veterinary-record pages only serve the
     NEXT meeting and vanish after race day, so each night we capture
     the upcoming meeting's 傷患紀錄 pages and upsert them. Idempotent:
     re-capturing the same meeting overwrites/upserts, never duplicates.
     There is no historical backfill; records accumulate forward.
  7. capture_vet_database — nightly parallel branch: one-page snapshot
     of the Veterinary Records Database (current horses' incident
     history) into raw.vet_database + Parquet. SEPARATE from
     raw.vet_record: this source has survivorship bias (retired horses
     disappear), never merge the two. Failure alerts via Discord but
     never blocks the race branch (own branch, trigger_rule=all_done).

Manual trigger: pass {"race_date": "YYYY-MM-DD"} in conf to run one
specific day (used for the 2026-12-09 dry-run / idempotency proof and
for the 2026-12-29 replacement meeting after that date).

Discord: on_failure_callback / on_success_callback post via
notify.py. With DISCORD_WEBHOOK_URL empty (the default) they just log.
"""
import os
import sys
from datetime import date, datetime

import pendulum
import psycopg2
import requests
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.timetables.trigger import CronTriggerTimetable

sys.path.insert(0, "/opt/airflow/hkjc")
sys.path.insert(0, "/opt/airflow/dags")

import backfill  # noqa: E402  (reused fetcher / loader / exporter)
import hkjc_download  # noqa: E402
import hkjc_parse  # noqa: E402
import hkjc_vet_database  # noqa: E402  (vet database snapshot)
import hkjc_vet_record  # noqa: E402  (veterinary-record capture)
from notify import notify_dag_success, notify_task_failure  # noqa: E402

HKJC_CODE = "/opt/airflow/hkjc"
DBT_DIR = "/opt/airflow/dbt"
LOCAL_TZ = pendulum.timezone("Asia/Hong_Kong")


def _race_date(context):
    """Race date for this run: conf override, else the logical date."""
    conf = context["dag_run"].conf or {}
    if conf.get("race_date"):
        return date.fromisoformat(conf["race_date"])
    return context["logical_date"].in_timezone(LOCAL_TZ).date()


def _conn():
    return psycopg2.connect(os.environ["HKJC_DSN"])


def _log_run(conn, race_date, step, status, rows=0, error=None):
    # ops.run_log.step is a CHECK constraint: download / parse / load /
    # validate / dbt / horse_info only. Export is logged as 'load'.
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO ops.run_log (run_date, step, status, rows_affected, "
            "error_message, started_at, finished_at) VALUES (%s, %s, %s, %s, %s, now(), now())",
            (race_date, step, status, rows, error),
        )
    conn.commit()


def update_calendar(**context):
    """Fetch this month + next month calendars and upsert race days.

    Nightly (2 pages) rather than monthly-on-the-28th: cheap, catches
    fixture changes, and self-heals if a night is missed. Header-month
    check in parse_calendar handles no-race months (August returns
    September's page -> 0 rows, never phantom days). Idempotent upsert
    on (race_date, venue); race_count stays NULL (unknown, not 0).
    """
    today = _race_date(context)
    months = [(today.year, today.month)]
    ny, nm = (today.year + 1, 1) if today.month == 12 else (today.year, today.month + 1)
    months.append((ny, nm))
    conn = _conn()
    session = requests.Session()
    total = 0
    try:
        for year, month in months:
            url = hkjc_download.build_url("calendar", year=year, month=month)
            dest = hkjc_download.dest_path("calendar", year=year, month=month)
            manifest = hkjc_download.download(url, dest, session=session)
            html_id = hkjc_download.record_manifest(conn, "calendar", manifest)
            df = hkjc_parse.parse_calendar(dest, year, month)
            with conn.cursor() as cur:
                for _, r in df.iterrows():
                    if r["venue"] not in ("ST", "HV"):
                        print(f"update_calendar: skip bad venue {r['venue']!r} on {r['race_date']}")
                        continue
                    cur.execute(
                        "INSERT INTO raw.racing_calendar "
                        "(race_date, venue, race_count, source_html_id) "
                        "VALUES (%s,%s,NULL,%s) "
                        "ON CONFLICT (race_date, venue) DO UPDATE "
                        "SET source_html_id = EXCLUDED.source_html_id, loaded_at = now()",
                        (r["race_date"], r["venue"], html_id))
                    total += 1
            conn.commit()
            print(f"update_calendar {year}-{month:02d}: {len(df)} race days upserted")
    finally:
        session.close()
        conn.close()
    return {"months": [f"{y}-{m:02d}" for y, m in months], "race_days": total}


def check_calendar(**context):
    """Short-circuit: False = not a race day (or a cancelled meeting)."""
    race_date = _race_date(context)
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT venue FROM raw.racing_calendar WHERE race_date = %s",
                (race_date,),
            )
            row = cur.fetchone()
            if not row:
                print(f"{race_date}: no race day in the calendar — exiting cleanly.")
                return False
            cur.execute(
                "SELECT status FROM ops.ingestion_state "
                "WHERE race_date = %s AND status = 'cancelled_meeting'",
                (race_date,),
            )
            if cur.fetchone():
                print(f"{race_date}: whole meeting cancelled — exiting cleanly.")
                return False
            venue = row[0]
    finally:
        conn.close()
    context["ti"].xcom_push(key="race_date", value=race_date.isoformat())
    context["ti"].xcom_push(key="venue", value=venue)
    print(f"{race_date}: race day at {venue} — proceeding.")
    return True


def fetch_and_load(**context):
    ti = context["ti"]
    race_date = date.fromisoformat(ti.xcom_pull(key="race_date", task_ids="check_calendar"))
    venue = ti.xcom_pull(key="venue", task_ids="check_calendar")
    conn = _conn()
    session = requests.Session()
    report = []
    try:
        day = backfill.run_day(conn, session, race_date, venue, report)
    finally:
        session.close()
        conn.close()
    status = day.get("status")
    print(f"fetch_and_load {race_date} {venue}: {day}")
    if status in ("complete", "cancelled_meeting"):
        return day
    # partial / failed: fail loudly so the day is retried, never hidden.
    raise AirflowException(
        f"{race_date} {venue}: status={status}, missing={day.get('missing')}, "
        f"error={day.get('error')}"
    )


def export_parquet(**context):
    ti = context["ti"]
    race_date = date.fromisoformat(ti.xcom_pull(key="race_date", task_ids="check_calendar"))
    conn = _conn()
    try:
        summary = backfill.export_parquet(conn, race_date, race_date)
        print(f"export_parquet {race_date}: {summary}")
        _log_run(conn, race_date, "load", "success",
                 sum(v[1] for k, v in summary.items() if isinstance(v, tuple)))
    finally:
        conn.close()



def capture_vet_records(**context):
    """Capture next meeting's veterinary records (傷患紀錄).

    Runs nightly regardless of whether today was a race day: the pages
    only exist before the meeting. Looks up the next race day after the
    logical date in raw.racing_calendar; if none within 7 days, exits
    cleanly. Ensures raw.vet_record exists (for volumes created before
    sql/002_vet_record.sql was added to initdb), then captures + upserts.
    """
    today = _race_date(context)
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT race_date, venue FROM raw.racing_calendar "
                "WHERE race_date > %s AND race_date <= %s + INTERVAL '7 days' "
                "ORDER BY race_date LIMIT 1", (today, today))
            row = cur.fetchone()
            if not row:
                print(f"capture_vet_records: no meeting within 7 days after {today} — nothing to capture.")
                return {"pages_ok": 0, "rows": 0, "skipped": True}
            next_date, venue = row[0], row[1]
            ddl = open(f"{HKJC_CODE}/sql/002_vet_record.sql", encoding="utf-8").read()
            cur.execute(ddl)
        conn.commit()
    finally:
        conn.close()
    summary = hkjc_vet_record.capture_meeting(
        next_date.isoformat(), venue,
        out_dir=f"{HKJC_CODE}/data/vet_record",
        dsn=os.environ.get("HKJC_DSN"))
    print(f"capture_vet_records {next_date} {venue}: {summary}")
    if summary["pages_ok"] == 0 and (next_date - today).days <= 2:
        raise AirflowException(
            f"vet capture got 0 pages for imminent meeting {next_date} {venue}")
    return summary


def capture_vet_database(**context):
    """Nightly snapshot of the Veterinary Records Database （傷患紀錄資料庫）.

    Current horses only (survivorship bias) — upserts into
    raw.vet_database, separate from raw.vet_record, plus Parquet/CSV/raw
    HTML under data/vet_database. Idempotent same-day rerun. Runs in its
    own branch so a failure here never blocks race-day fetch/dbt; the
    failure callback still alerts on Discord.
    """
    today = _race_date(context)
    summary = hkjc_vet_database.capture(
        out_dir=f"{HKJC_CODE}/data/vet_database",
        snapshot_date=today.isoformat(),
        dsn=os.environ.get("HKJC_DSN"))
    print(f"capture_vet_database {today}: {summary}")
    if not summary["rows"]:
        raise AirflowException("vet database capture returned 0 rows")
    return summary


default_args = {
    "owner": "hkjc",
    "retries": 0,
    "on_failure_callback": notify_task_failure,
}

with DAG(
    dag_id="hkjc_daily",
    default_args=default_args,
    description="HKJC daily race-results pipeline (calendar-driven)",
    # CronTriggerTimetable, NOT a bare cron string: a bare cron string is a
    # CronDataIntervalTimetable, which fires at the END of the data interval
    # (logical date = previous day), and its cron is read in the DAG timezone
    # (Asia/Hong_Kong from start_date), so "30 15" would have fired 15:30 HKT
    # the next day, mid-race, with race_date one day behind. This triggers
    # at 23:30 HKT with logical date = that same day, which is what
    # _race_date() and capture_vet_records() assume.
    schedule=CronTriggerTimetable("30 23 * * *", timezone="Asia/Hong_Kong"),
    # start_date must be BEFORE any race_date a manual trigger may use:
    # a run whose logical date precedes start_date is marked success
    # with zero task instances (seen 2026-12-11: a 2026-12-09 trigger
    # against start_date 2026-12-12 did exactly that). catchup=False
    # means the nightly schedule still only runs from now on.
    start_date=datetime(2026, 12, 1, tzinfo=LOCAL_TZ),
    catchup=False,
    tags=["hkjc"],
    on_success_callback=notify_dag_success,
) as dag:
    cal = PythonOperator(
        task_id="update_calendar",
        python_callable=update_calendar,
        retries=1,
        retry_delay=pendulum.duration(minutes=10),
    )

    check = ShortCircuitOperator(
        task_id="check_calendar",
        python_callable=check_calendar,
        trigger_rule="all_done",  # calendar fetch failure must not block tonight
    )

    fetch = PythonOperator(
        task_id="fetch_and_load",
        python_callable=fetch_and_load,
        retries=1,
        retry_delay=pendulum.duration(minutes=10),  # HKJC throttling cooldown
    )

    validate = BashOperator(
        task_id="validate",
        bash_command=f"python {HKJC_CODE}/validate.py",
        # .get() so DAG parsing never fails on a missing env var; if the
        # DSN really is empty, validate.py fails loudly at run time.
        env={"HKJC_DSN": os.environ.get("HKJC_DSN", "")},
    )

    export = PythonOperator(
        task_id="export_parquet",
        python_callable=export_parquet,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && dbt deps --profiles-dir {DBT_DIR} && dbt run --profiles-dir {DBT_DIR}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_DIR}",
    )

    vet = PythonOperator(
        task_id="capture_vet_records",
        python_callable=capture_vet_records,
        retries=1,
        retry_delay=pendulum.duration(minutes=10),
        trigger_rule="all_done",
    )

    vetdb = PythonOperator(
        task_id="capture_vet_database",
        python_callable=capture_vet_database,
        retries=1,
        retry_delay=pendulum.duration(minutes=10),
        trigger_rule="all_done",
    )

    cal >> check >> fetch >> validate >> export >> dbt_run >> dbt_test
    cal >> vet  # vet branch: nightly even on non-race days
    cal >> vetdb  # vet database snapshot: own branch, never blocks racing
