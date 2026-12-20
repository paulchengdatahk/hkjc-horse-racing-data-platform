"""Validate raw.dividend (and friends) in Postgres, plus cancelled-race handling.

Checks run on the dividend rows and the rest of raw.*:
 1. No NULLs in pool / winning_combination / dividend_raw.
 2. No '詳情' rows, no 騎師王 / 練馬師王 rows, no overseas race_ids.
 3. No duplicate (race_id, pool, winning_combination) — PK enforces it,
    this re-checks from the data side.
 4. Per race, 獨贏 / 位置 counts follow the HKJC rules, derived from
    raw.race_result (not a rigid 1x/3x):
      - 獨贏 rows = number of horses finishing 1st. Normally 1; a dead
        heat for 1st ("1 平頭馬") gives 2 (e.g. 2026-03-15-ST-6,
        2026-03-18-HV-1).
      - 位置 rows = placed horses: 1st-2nd when the race had < 7 runners
        (HKJC pays only 2 places; e.g. the six 6-runner races
        2026-01-21-ST-4, 2026-02-01-ST-3, 2026-03-01-ST-7,
        2026-04-12-ST-1, 2026-09-06-ST-3, 2026-11-22-ST-7), else
        1st-3rd, expanded by a dead heat for 3rd ("3 平頭馬") to 4
        (e.g. 2026-02-04-HV-4, 2026-06-24-HV-8, 2026-11-14-ST-7).
      - A cancelled race (raw.race.status='cancelled', e.g.
        2026-11-14-ST-6) has exactly 1 獨贏 + 1 位置 row, both with
        winning_combination '-' and dividend_raw '退款'.
 5. Every dividend_raw is one of the legitimate HKJC formats:
      - a plain number (commas allowed), e.g. '3,075.00'
      - a number with a per-unit suffix, e.g. '349,150.00/$1.0'
        (HKJC quotes 四重彩 per $1 on some days; the numeric part is
        the dividend — verified in the source HTML, e.g.
        2026-09-13-ST-7 and 2026-11-08-ST-7)
      - '退款' (refund) for the single-race pools of a cancelled race
        (2026-11-14-ST-6)
    Anything else fails.
 6. winning_combination is horse numbers / commas / slashes, EXCEPT the
    legitimate HKJC formats, kept verbatim in raw; staging must not try
    to split them into horse numbers:
      - '任何組合' (三T安慰獎)
      - '>' in 孖T combinations (e.g. '8>7,9,12/2,4,7')
      - 'F' as a leg of a cross-race pool, meaning that leg's race was
        cancelled / void (e.g. '12/F', 'F/9' on 2026-11-14-ST-6/7)
      - '-' as the whole combination of a cancelled race
        (2026-11-14-ST-6, all single-race pools)
 7. Race numbers are contiguous 1..max per day — a gap is NOT silently
    skipped. See cancelled-race handling below.

Cancelled races (design, Tech Lead decision 2026-12-11):
 - A missing race number is reported as a GAP, never auto-filled.
 - To decide cancelled vs failed, the loader must re-check the source
   HTML for explicit cancellation evidence (page text containing
   '取消', or a race block with a heading but no result/dividend table).
 - Only with that evidence may raw.race be written with
   status='cancelled' and ops.ingestion_state.cancelled_races += 1.
 - Without evidence the day stays status='partial'/'failed' in
   ops.ingestion_state, with the missing race numbers in last_error,
   and the backfill resumes from that day. Never mark a day 'complete'
   while expected_races != completed + cancelled.
 - Withdrawn horses are different from cancelled races: a withdrawn
   horse is one row with status='withdrawn' inside a completed race
   (see raw.race_result, e.g. J176 on 2026-12-09-HV-1).

Usage: python validate.py [--dsn ...]   exits 0 if all checks pass.
"""
import argparse
import os
import re
import sys

import psycopg2

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5432/hkjc"

# A winning_combination is legitimate if it only uses horse numbers and
# the HKJC markers above. 'F' = a leg whose race was cancelled/void,
# '-' = a cancelled race's (single) combination.
COMBO_RE = re.compile(r"^(?:[0-9,\s/>F-]+|.*任何組合.*)$")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", default=os.environ.get("HKJC_DSN", DEFAULT_DSN))
    args = ap.parse_args()
    conn = psycopg2.connect(args.dsn)
    cur = conn.cursor()
    failures = []

    def check(name, sql, expect_zero=True):
        cur.execute(sql)
        n = cur.fetchone()[0]
        status = "OK " if (n == 0 if expect_zero else n > 0) else "FAIL"
        print(f"[{status}] {name}: {n}")
        if status == "FAIL":
            failures.append(name)
        return n

    check("dividend NULL pool/combo/dividend",
          "SELECT count(*) FROM raw.dividend WHERE pool IS NULL OR pool='' "
          "OR winning_combination IS NULL OR winning_combination='' "
          "OR dividend_raw IS NULL OR dividend_raw=''")
    check("dividend '詳情' rows",
          "SELECT count(*) FROM raw.dividend WHERE dividend_raw='詳情'")
    check("dividend 騎師王/練馬師王 rows",
          "SELECT count(*) FROM raw.dividend WHERE pool LIKE '%王%'")
    check("dividend overseas race_ids (12/13 on 2026-05-03)",
          "SELECT count(*) FROM raw.dividend WHERE race_id IN "
          "('2026-05-03-ST-12','2026-05-03-ST-13')")
    check("dividend duplicate PKs",
          "SELECT count(*) FROM (SELECT race_id, pool, winning_combination "
          "FROM raw.dividend GROUP BY 1,2,3 HAVING count(*)>1) d")
    # Legitimate dividend_raw: plain number, number with a /$unit suffix,
    # or '退款' for a cancelled race. Anything else is a real problem.
    check("dividend dividend_raw not a legitimate HKJC format",
          "SELECT count(*) FROM raw.dividend WHERE "
          "dividend_raw !~ '^[0-9,]+(\\.[0-9]+)?(/\\$[^/]+)?$' "
          "AND dividend_raw <> '退款'")

    # Per race: 獨贏 / 位置 counts follow the HKJC rules, derived from
    # raw.race_result finish positions (numeric part of finish_position;
    # '1 平頭馬' counts as a 1st, etc.). Cancelled races are special:
    # exactly 1 win + 1 place, both refunded.
    # Aggregate dividend and race_result separately (a direct JOIN would
    # fan out and multiply the counts), then compare per race.
    cur.execute(
        "SELECT dc.race_id, r.status, dc.win_n, dc.place_n, "
        "  rr.runners, rr.win_exp, rr.place3_exp, rr.place2_exp "
        "FROM (SELECT race_id, "
        "  sum(CASE WHEN pool='獨贏' THEN 1 ELSE 0 END) AS win_n, "
        "  sum(CASE WHEN pool='位置' THEN 1 ELSE 0 END) AS place_n "
        "  FROM raw.dividend GROUP BY race_id) dc "
        "JOIN raw.race r ON r.race_id = dc.race_id "
        "LEFT JOIN (SELECT race_id, "
        "  count(*) FILTER (WHERE finish_position IS NOT NULL "
        "    AND finish_position NOT LIKE 'WV%') AS runners, "
        "  count(*) FILTER (WHERE finish_position ~ '^1( |$)') AS win_exp, "
        "  count(*) FILTER (WHERE finish_position ~ '^[123]( |$)') AS place3_exp, "
        "  count(*) FILTER (WHERE finish_position ~ '^[12]( |$)') AS place2_exp "
        "  FROM raw.race_result GROUP BY race_id) rr "
        "  ON rr.race_id = dc.race_id "
        "ORDER BY dc.race_id")
    bad = []
    n_races = 0
    for race_id, status, win_n, place_n, runners, win_exp, place3_exp, place2_exp in cur.fetchall():
        n_races += 1
        if status == "cancelled":
            exp_win, exp_place = 1, 1
        else:
            exp_win = win_exp
            exp_place = place2_exp if (runners or 0) < 7 else place3_exp
        if win_n != exp_win or place_n != exp_place:
            bad.append((race_id, f"win {win_n}!=exp {exp_win}",
                        f"place {place_n}!=exp {exp_place}",
                        f"runners={runners} status={status}"))
    print(f"[{'OK ' if not bad else 'FAIL'}] every race: 獨贏/位置 per HKJC rules "
          f"(dead heat / <7 runners / cancelled): "
          f"{bad or f'all {n_races} races pass'}")
    if bad:
        failures.append("win/place per race")

    # Cancelled races: every single-race pool must be a refund.
    check("cancelled race single-race pools are all 退款",
          "SELECT count(*) FROM raw.dividend d JOIN raw.race r "
          "ON r.race_id = d.race_id WHERE r.status = 'cancelled' "
          "AND d.pool IN ('獨贏','位置','連贏','位置Q','二重彩','三重彩',"
          "'單T','四連環','四重彩') AND d.dividend_raw <> '退款'")

    # race-number contiguity per day
    cur.execute("SELECT race_date, array_agg(DISTINCT race_no ORDER BY race_no) "
                "FROM raw.dividend GROUP BY race_date ORDER BY race_date")
    for race_date, arr in cur.fetchall():
        gap = [n for n in range(1, max(arr) + 1) if n not in arr]
        print(f"[{'OK ' if not gap else 'FAIL'}] {race_date} race numbers contiguous {arr}, gap={gap or 'none'}")
        if gap:
            failures.append(f"gap {race_date}: {gap}")

    # winning_combination formats: report the legitimate exceptions
    cur.execute("SELECT race_id, pool, winning_combination FROM raw.dividend "
                "WHERE winning_combination !~ '^[0-9,\\s/]+$'")
    weird = cur.fetchall()
    print(f"[INFO] winning_combination with non-numeric text ({len(weird)} rows, "
          "expected: 任何組合 / '>' / 'F' leg / '-' cancelled, kept verbatim in raw):")
    for r in weird:
        print("       ", r)
    legit = all(bool(COMBO_RE.match(c)) for _, _, c in weird)
    print(f"[{'OK ' if legit else 'FAIL'}] all non-numeric combos are legitimate HKJC formats")
    if not legit:
        failures.append("unexpected combo format")

    # Dividend range: numeric part only — strip the /$unit suffix and
    # exclude '退款' rows (cancelled race), which are not dividends.
    cur.execute(
        "SELECT min(split_part(replace(dividend_raw,',',''),'/',1)::numeric), "
        "max(split_part(replace(dividend_raw,',',''),'/',1)::numeric) "
        "FROM raw.dividend WHERE dividend_raw ~ '^[0-9]';")
    print("[INFO] dividend range (numeric part, 退款 excluded):", cur.fetchone())

    print()
    if failures:
        print("VALIDATION FAILED:", failures)
        return 1
    print("VALIDATION PASSED: all dividend checks pass.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
