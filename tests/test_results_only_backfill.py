"""Tests for results-only historical backfill.

Database tests run only when HKJC_TEST_DSN points at a disposable
Postgres database and HKJC_TEST_ALLOW_DROP=1 is set.  The mock
downloader writes fixture HTML to the destination path; no network or
live HKJC scraping is used.
"""
import importlib
import os
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import backfill  # noqa: E402
from hkjc_parse import parse_racing_result  # noqa: E402
from load_samples import ValidationError, validate_racing_result_frame  # noqa: E402


def race_html(race_no=1, expected=2, rows=None, cancelled=False,
              whole_meeting_cancelled=False):
    nav = "".join(
        f'<img src="/rt_{n}.gif">' for n in range(1, expected + 1)
    )
    if whole_meeting_cancelled:
        return ("<html><body>是次賽事取消</body></html>")
    if cancelled:
        return (f'<html><body><table class="f_fs12 js_racecard"><tr><td>{nav}'
                f"</td></tr></table>第 {race_no} 場賽事取消</body></html>")
    if rows is None:
        rows = [
            (1, 4, "勝利寶石", "P310", None, "利敬國", "TKH", "丁冠豪"),
            (2, 3, "超能量", "B294", "PZ", "潘頓", None, "高伯新"),
        ]
    body_rows = []
    for pos, horse_no, horse, horse_id, jockey_id, jockey, trainer_id, trainer in rows:
        horse_cell = f'<a href="/horse?horseid=HK_2012_{horse_id}">{horse} ({horse_id})</a>'
        jockey_cell = (
            f'<a href="/jockeyprofile?jockeyid={jockey_id}">{jockey}</a>'
            if jockey_id else jockey
        )
        trainer_cell = (
            f'<a href="/trainerprofile?trainerid={trainer_id}">{trainer}</a>'
            if trainer_id else trainer
        )
        body_rows.append(
            "<tr>"
            f"<td>{pos}</td><td>{horse_no}</td><td>{horse_cell}</td>"
            f"<td>{jockey_cell}</td><td>{trainer_cell}</td>"
            "<td>120</td><td>1000</td><td>1</td><td>-</td><td>111</td>"
            "<td>0:56.69</td><td>4.6</td></tr>"
        )
    return f"""<html><body>
    <table class="f_fs12 js_racecard"><tr><td>{nav}</td></tr></table>
    <div>第四班 - 1000米 - (60-40)</div>
    <div class="race_tab"><table><tbody class="f_fs13">
      <tr><td>a</td><td>b</td><td>c</td></tr>
      <tr><td>a</td><td>b</td><td>好地</td></tr>
      <tr><td>a</td><td>b</td><td>草地</td></tr>
      <tr><td>夏慤讓賽</td><td>b</td><td>c</td></tr>
    </tbody></table></div>
    <table class="f_tac table_bd draggable"><tbody>
    {''.join(body_rows)}
    </tbody></table></body></html>"""


def sectional_html():
    return """<html><body><div>賽事日期: 02/09/2018, 沙田</div>
    <p class="bg_blue color_w font_wb">第1場</p>
    <table class="table_bd f_tac race_table"><tbody>
    <tr><td>1</td><td>4</td><td>勝利寶石 (P310)</td>
    <td>x\n13.0</td><td>x\n11.0</td><td>x\n11.0</td><td></td><td></td><td></td>
    <td>0:56.69</td></tr>
    </tbody></table></body></html>"""


def dividend_html():
    return """<html><body>
    <table class="f_fs12 js_racecard"><tr><td>沙田:</td></tr></table>
    <div class="margin_top15">第 1 場
      <table class="f_fs13 f_tac dividends"><tbody>
      <tr><td>獨贏</td><td>4</td><td>46.0</td></tr>
      </tbody></table>
    </div></body></html>"""


class SeasonAndCancellationTests(unittest.TestCase):
    def test_season_range(self):
        self.assertEqual(
            backfill.parse_season("2018-2019"),
            (date(2018, 9, 1), date(2019, 7, 31)),
        )

    def test_invalid_seasons_rejected(self):
        for value in ("2018-2020", "2019-2018", "2018/2019", "18-19", ""):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    backfill.parse_season(value)

    def test_season_and_dates_conflict(self):
        with self.assertRaises(ValueError):
            backfill.resolve_date_range("2018-09-01", None, "2018-2019")

    def test_cancellation_requires_explicit_evidence(self):
        self.assertTrue(backfill.has_explicit_cancellation_evidence(
            "<p>第 3 場賽事取消</p>"))
        self.assertFalse(backfill.has_explicit_cancellation_evidence(
            "<p>暫無賽果</p>"))
        self.assertFalse(backfill.has_explicit_cancellation_evidence(""))
        self.assertTrue(backfill.has_whole_meeting_cancellation_evidence(
            "<p>是次賽事取消</p>"))
        self.assertFalse(backfill.has_whole_meeting_cancellation_evidence(
            "<p>第 3 場賽事取消</p>"))


class ParserWithdrawnCodeTests(unittest.TestCase):
    def test_wv_and_wx_are_withdrawn_without_finish_position(self):
        rows = [
            (1, 3, "眾威旺", "CH327", None, "杜利萊", None, "呂健威"),
            ("WV", "", "退賽馬一", "J176", None, "---", None, "練馬師一"),
            ("WX", "", "風雲赤子", "CK106", None, "", None, "孫達志"),
            ("", "", "凝妙星", "K444", None, "田泰安", None, "大衛希斯"),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "local_result_2009-12-27_4_ST.html"
            path.write_text(race_html(race_no=4, expected=10, rows=rows))
            frame, meta = parse_racing_result(path)

        self.assertEqual(meta["rows"], 4)
        self.assertEqual(frame.loc[0, "status"], "completed")
        self.assertEqual(frame.loc[0, "finish_position"], "1")
        for index in (1, 2, 3):
            with self.subTest(index=index):
                self.assertEqual(frame.loc[index, "status"], "withdrawn")
                self.assertIsNone(frame.loc[index, "finish_position"])
        self.assertIsNone(frame.loc[1, "jockey_name"])
        self.assertIsNone(frame.loc[2, "jockey_name"])
        # Blank result + blank horse number is withdrawn even with a
        # declared jockey, and the declared name is preserved.
        self.assertEqual(frame.loc[3, "jockey_name"], "田泰安")
        stats = validate_racing_result_frame(frame)
        self.assertEqual(stats["completed_rows"], 1)
        self.assertEqual(stats["withdrawn_rows"], 3)


class ValidationTests(unittest.TestCase):
    def frame(self, **overrides):
        row = {
            "race_id": "2018-09-02-ST-1", "race_date": "2018-09-02",
            "race_no": 1, "venue": "ST", "horse_id": "P310",
            "horse_name": "勝利寶石", "status": "completed",
            "jockey_id": None, "jockey_name": "利敬國",
            "trainer_id": None, "trainer_name": "丁冠豪",
            "finish_position": "1",
        }
        row.update(overrides)
        return pd.DataFrame([row])

    def test_retired_null_ids_allowed_with_names(self):
        stats = validate_racing_result_frame(self.frame())
        self.assertEqual(stats["jockey_id_null_rows"], 1)
        self.assertEqual(stats["trainer_id_null_rows"], 1)
        self.assertEqual(stats["horse_id_null_rows"], 0)

    def test_missing_horse_id_rejected(self):
        with self.assertRaises(ValidationError):
            validate_racing_result_frame(self.frame(horse_id=None))

    def test_missing_names_rejected(self):
        for field in ("horse_name", "jockey_name", "trainer_name"):
            with self.subTest(field=field):
                with self.assertRaises(ValidationError):
                    validate_racing_result_frame(self.frame(**{field: ""}))

    def test_duplicate_key_rejected(self):
        frame = pd.concat([self.frame(), self.frame()], ignore_index=True)
        with self.assertRaisesRegex(ValidationError, "duplicate"):
            validate_racing_result_frame(frame)

    def test_withdrawn_without_jockey_allowed(self):
        stats = validate_racing_result_frame(self.frame(
            status="withdrawn", jockey_name=None, finish_position=None))
        self.assertEqual(stats["withdrawn_rows"], 1)


class EntryPointImportTests(unittest.TestCase):
    def test_documented_scripts_import(self):
        for module in (
            "backfill", "reload_from_disk", "fix_unknown_races",
            "hkjc_horse_info", "validate", "parse_to_parquet",
            "hkjc_vet_record", "hkjc_vet_database", "hkjc_download",
            "hkjc_parse", "load_samples",
        ):
            with self.subTest(module=module):
                importlib.import_module(module)


@unittest.skipUnless(
    os.environ.get("HKJC_TEST_DSN") and os.environ.get("HKJC_TEST_ALLOW_DROP") == "1",
    "set HKJC_TEST_DSN and HKJC_TEST_ALLOW_DROP=1 for disposable Postgres tests",
)
class DatabaseBackfillTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import psycopg2

        cls.psycopg2 = psycopg2
        cls.dsn = os.environ["HKJC_TEST_DSN"]
        conn = psycopg2.connect(cls.dsn)
        try:
            with conn.cursor() as cur:
                cur.execute("DROP SCHEMA IF EXISTS ops CASCADE")
                cur.execute("DROP SCHEMA IF EXISTS raw CASCADE")
                cur.execute("DROP SCHEMA IF EXISTS staging CASCADE")
                cur.execute("DROP SCHEMA IF EXISTS mart CASCADE")
                cur.execute((ROOT / "sql" / "001_schema.sql").read_text())
                cur.execute((ROOT / "sql" / "004_results_only_backfill.sql").read_text())
            conn.commit()
        finally:
            conn.close()

    def setUp(self):
        self.conn = self.psycopg2.connect(self.dsn)
        with self.conn.cursor() as cur:
            cur.execute(
                """TRUNCATE ops.raw_html_manifest, ops.ingestion_state, ops.run_log,
                           raw.racing_calendar, raw.race, raw.race_result,
                           raw.sectional_result, raw.dividend, raw.horse_info
                   RESTART IDENTITY CASCADE"""
            )
        self.conn.commit()
        self.tmp = tempfile.TemporaryDirectory()
        self.progress = Path(self.tmp.name) / "progress.jsonl"
        self.calls = []
        # Redirect destination paths into the temp tree for this test.
        self.original_dest_path = backfill.dest_path
        base = Path(self.tmp.name) / "data" / "raw_html"

        def temp_dest_path(source_type, **kw):
            path = self.original_dest_path(source_type, **kw)
            return base / path.relative_to(backfill.ROOT / "data" / "raw_html")

        backfill.dest_path = temp_dest_path

    def tearDown(self):
        backfill.dest_path = self.original_dest_path
        self.conn.close()
        self.tmp.cleanup()

    def downloader(self, pages):
        def fetch(session, source_type, dest, url, conn, race_date=None,
                  race_no=None, venue=None, sleep_seconds=None,
                  commit_manifest=False):
            self.calls.append((source_type, race_no))
            key = (source_type, race_no)
            if key not in pages:
                raise RuntimeError(f"mock page missing: {key}")
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(pages[key], encoding="utf-8")
            return None, True, False

        return fetch

    def counts(self):
        with self.conn.cursor() as cur:
            cur.execute(
                """SELECT (SELECT count(*) FROM raw.race),
                          (SELECT count(*) FROM raw.race_result),
                          (SELECT count(*) FROM raw.sectional_result),
                          (SELECT count(*) FROM raw.dividend),
                          (SELECT count(*) FROM raw.race_result WHERE horse_id IS NULL),
                          (SELECT count(*) FROM raw.race_result WHERE jockey_id IS NULL),
                          (SELECT count(*) FROM raw.race_result WHERE trainer_id IS NULL)"""
            )
            return cur.fetchone()

    def state(self):
        with self.conn.cursor() as cur:
            cur.execute(
                """SELECT status, results_status, sectional_done, dividend_done,
                          results_expected_races, results_completed_races,
                          results_cancelled_races, results_missing_races,
                          results_result_rows, results_last_error
                   FROM ops.ingestion_state
                   WHERE race_date='2018-09-02' AND venue='ST'"""
            )
            return cur.fetchone()

    def run_day_helper(self, pages, results_only=True, race_date=date(2018, 9, 2)):
        report = []
        day = backfill.run_day(
            self.conn, None, race_date, "ST", report,
            results_only=results_only,
            downloader=self.downloader(pages),
            sleep_seconds=0,
            progress_path=self.progress,
        )
        return day

    def test_results_only_skips_other_sources_and_separates_status(self):
        pages = {
            ("racing_result", 1): race_html(1, expected=2),
            ("racing_result", 2): race_html(2, expected=2),
        }
        day = self.run_day_helper(pages, results_only=True)
        self.assertEqual(day["status"], "partial")
        self.assertEqual(day["results_status"], "complete")
        self.assertEqual(self.counts(), (2, 4, 0, 0, 0, 2, 2))
        self.assertEqual([c[0] for c in self.calls], ["racing_result"] * 2)
        state = self.state()
        self.assertEqual(state[:4], ("partial", "complete", False, False))
        self.assertEqual(state[4:9], (2, 2, 0, 0, 4))

    def test_full_mode_unchanged(self):
        pages = {
            ("racing_result", 1): race_html(1, expected=1),
            ("sectional", None): sectional_html(),
            ("dividend", None): dividend_html(),
        }
        day = self.run_day_helper(pages, results_only=False)
        self.assertEqual(day["status"], "complete")
        self.assertEqual(day["results_status"], "complete")
        self.assertEqual(self.counts(), (1, 2, 1, 1, 0, 1, 1))
        self.assertEqual(
            [c[0] for c in self.calls],
            ["racing_result", "sectional", "dividend"],
        )

    def test_explicit_cancelled_race(self):
        pages = {
            ("racing_result", 1): race_html(1, expected=2),
            ("racing_result", 2): race_html(2, expected=2, cancelled=True),
        }
        day = self.run_day_helper(pages)
        self.assertEqual(day["results_status"], "complete")
        self.assertEqual(day["cancelled"], 1)
        self.assertEqual(self.state()[6], 1)

    def test_missing_meeting_unverified_not_cancelled(self):
        pages = {("racing_result", 1): "<html><body>暫無賽果</body></html>"}
        day = self.run_day_helper(pages, race_date=date(2018, 9, 16))
        self.assertEqual(day["status"], "partial")
        self.assertEqual(day["results_status"], "partial")
        self.assertIn("not cancelled", day["error"])
        with self.conn.cursor() as cur:
            cur.execute(
                """SELECT status, results_status FROM ops.ingestion_state
                   WHERE race_date='2018-09-16' AND venue='ST'"""
            )
            self.assertEqual(cur.fetchone(), ("partial", "partial"))
            cur.execute("SELECT count(*) FROM raw.race WHERE race_date='2018-09-16'")
            self.assertEqual(cur.fetchone()[0], 0)

    def test_whole_meeting_explicit_cancellation(self):
        pages = {
            ("racing_result", 1): race_html(whole_meeting_cancelled=True)
        }
        day = self.run_day_helper(pages, race_date=date(2018, 9, 16))
        self.assertEqual(day["status"], "cancelled_meeting")
        self.assertEqual(day["results_status"], "cancelled_meeting")

    def test_validation_failure_rolls_back_whole_day(self):
        duplicate_rows = [
            (1, 4, "勝利寶石", "P310", None, "利敬國", "TKH", "丁冠豪"),
            (2, 4, "勝利寶石", "P310", "PZ", "潘頓", None, "高伯新"),
        ]
        pages = {
            ("racing_result", 1): race_html(1, expected=2),
            ("racing_result", 2): race_html(2, expected=2, rows=duplicate_rows),
        }
        day = self.run_day_helper(pages)
        self.assertEqual(day["status"], "failed")
        self.assertEqual(day["results_status"], "failed")
        self.assertIn("duplicate", day["error"])
        self.assertEqual(self.counts()[:4], (0, 0, 0, 0))
        self.assertEqual(self.state()[:2], ("failed", "failed"))

    def test_double_run_idempotent(self):
        pages = {
            ("racing_result", 1): race_html(1, expected=2),
            ("racing_result", 2): race_html(2, expected=2),
        }
        self.run_day_helper(pages)
        first = self.counts()
        self.run_day_helper(pages)
        self.assertEqual(self.counts(), first)
        self.assertEqual(first, (2, 4, 0, 0, 0, 2, 2))


if __name__ == "__main__":
    unittest.main()
