"""補兩場 unknown 賽果，淨係呢兩場，唔跑全日。

2026-01-18-ST-6 同 2026-12-09-HV-9：有派彩、冇賽果行，
validator 全歷史掃描因此 fail。呢個 script 對每場：
1. 強制重新下載該場 LocalResults HTML（覆蓋舊壞檔）
2. 用現有 load_racing_result 入庫（upsert，冪等）
3. 印入庫行數同 race status
唔掂其他任何 data。跑完之後 clear validate 重跑成個 DAG 下游。
"""
import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import psycopg2
import requests

from hkjc_download import build_url, dest_path, download, record_manifest
from load_samples import DEFAULT_DSN, load_racing_result

RACES = [("2026-01-18", "ST", 6), ("2026-12-09", "HV", 9)]


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Re-download and reload the two known unknown races."
    )
    parser.add_argument("--dsn", default=os.environ.get("HKJC_DSN", DEFAULT_DSN))
    args = parser.parse_args(argv)
    dsn = args.dsn
    conn = psycopg2.connect(dsn)
    session = requests.Session()
    for date, venue, race_no in RACES:
        race_id = f"{date}-{venue}-{race_no}"
        url = build_url("racing_result", date=date, venue=venue, race_no=race_no)
        dest = dest_path("racing_result", date=date, venue=venue, race_no=race_no)
        print(f"[{race_id}] download {url}")
        manifest = download(url, dest, session=session)
        print(f"[{race_id}] http {manifest.get('http_status')} "
              f"bytes {manifest.get('bytes')}")
        record_manifest(conn, "racing_result", manifest,
                        race_date=date, race_no=race_no, venue=venue)
        with conn.cursor() as cur:
            n_race, n_rows = load_racing_result(
                cur, dest, expected_race_id=race_id,
                expected_race_date=date, expected_venue=venue,
                expected_race_no=race_no)
            cur.execute("SELECT status FROM raw.race WHERE race_id=%s", (race_id,))
            status = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM raw.race_result WHERE race_id=%s",
                        (race_id,))
            total = cur.fetchone()[0]
        conn.commit()
        print(f"[{race_id}] loaded race={n_race} rows={n_rows} "
              f"status={status} race_result_total={total}")
        if n_rows == 0:
            print(f"[{race_id}] WARNING: 0 rows parsed, page may still have "
                  f"no result table. Do not clear validate yet.")
    conn.close()
    print("done. Next: clear validate task in Airflow UI (downstream too), "
          "or run validate.py manually first.")


if __name__ == "__main__":
    main()
