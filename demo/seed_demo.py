#!/usr/bin/env python3
"""Deterministic synthetic demo seed. No real HKJC data, names, or results.

Generates raw.* rows sufficient for all dbt staging/mart models:
racing_calendar, race, race_result, sectional_result, dividend,
horse_info, vet_record, vet_database. Names are Demo Horse/Jockey/Trainer.
Usage inside stack: python demo/seed_demo.py  (reads HKJC_DSN)
Offline check:       python demo/seed_demo.py --sql > demo_seed.sql
"""
import argparse, hashlib, os, random, sys
from datetime import date, timedelta

RNG = random.Random(20261220)
HORSES = [(f"DEMO{i:03d}", f"Demo Horse {i:02d}") for i in range(1, 121)]
JOCKEYS = [(f"DJ{i:02d}", f"Demo Jockey {i:02d}") for i in range(1, 25)]
TRAINERS = [(f"DT{i:02d}", f"Demo Trainer {i:02d}") for i in range(1, 21)]
VET_DETAILS = ["示範不良於行紀錄", "示範流血紀錄", "示範手術紀錄", "示範受傷紀錄"]
DISTANCES = [1000, 1200, 1400, 1600, 1800, 2000]
CLASSES = ["第一班", "第二班", "第三班", "第四班", "第五班"]
GOINGS = ["好地", "好至快地", "黏地"]

def q(v):
    if v is None: return "NULL"
    if isinstance(v, bool): return "true" if v else "false"
    if isinstance(v, (int, float)): return str(v)
    return "'" + str(v).replace("'", "''") + "'"

def build():
    stmts = ["BEGIN;",
      "DELETE FROM raw.vet_database WHERE horse_id LIKE 'DEMO%';",
      "DELETE FROM raw.vet_record WHERE horse_id LIKE 'DEMO%';",
      "DELETE FROM raw.dividend WHERE race_id LIKE '%-DEMO-%';",
      "DELETE FROM raw.sectional_result WHERE race_id LIKE '%-DEMO-%';",
      "DELETE FROM raw.race_result WHERE race_id LIKE '%-DEMO-%';",
      "DELETE FROM raw.race WHERE race_id LIKE '%-DEMO-%';",
      "DELETE FROM raw.horse_info WHERE horse_id LIKE 'DEMO%';"]
    for hid, name in HORSES:
        stmts.append(f"INSERT INTO raw.horse_info (horse_id,horse_name,origin_country,age,colour,gender,import_type,owner,trainer_name,rating_current,rating_season_start,sire,dam,dams_sire,import_date) VALUES ({q(hid)},{q(name)},'Demo',5,'Bay','Gelding','Demo','Demo Owner',{q(RNG.choice(TRAINERS)[1])},{RNG.randint(40,100)},{RNG.randint(40,100)},'Demo Sire','Demo Dam','Demo Damsire','2025-08-01') ON CONFLICT (horse_id) DO NOTHING;")
    start = date(2025, 9, 7)
    race_days = [start + timedelta(days=7*i) for i in range(36)]
    for di, rdate in enumerate(race_days):
        venue = "ST" if di % 2 == 0 else "HV"
        stmts.append(f"INSERT INTO raw.racing_calendar (race_date,venue,race_count) VALUES ({q(rdate)},{q(venue)},8) ON CONFLICT (race_date,venue) DO UPDATE SET race_count=8;")
        for race_no in range(1, 9):
            race_id = f"{rdate}-DEMO-{venue}-{race_no}"
            dist, cls, going = RNG.choice(DISTANCES), RNG.choice(CLASSES), RNG.choice(GOINGS)
            stmts.append(f"INSERT INTO raw.race (race_id,race_date,race_no,venue,race_name,class,distance_m,marks,going,course,status) VALUES ({q(race_id)},{q(rdate)},{race_no},{q(venue)},'Demo Race {race_no}',{q(cls)},{dist},'60-40',{q(going)},'Demo Course','completed') ON CONFLICT (race_id) DO NOTHING;")
            runners = RNG.sample(HORSES, 12)
            order = runners[:]; RNG.shuffle(order)
            for pos, (hid, hname) in enumerate(order, 1):
                jid, jname = RNG.choice(JOCKEYS); tid, tname = RNG.choice(TRAINERS)
                odds = round(max(1.1, RNG.lognormvariate(2.2, 0.9)), 1)
                draw = RNG.randint(1, 12)
                stmts.append(f"INSERT INTO raw.race_result (race_id,horse_id,horse_name,horse_source_ref,horse_no,finish_position,status,jockey_id,jockey_name,trainer_id,trainer_name,actual_weight,horse_weight,draw,lbw,running_position_raw,finish_time_raw,win_odds_raw) VALUES ({q(race_id)},{q(hid)},{q(hname)},{q('DEMO_'+hid)},{pos},{q(str(pos))},'completed',{q(jid)},{q(jname)},{q(tid)},{q(tname)},126,1100,{draw},'1.0','1 1 1','1.10.00',{q(str(odds))}) ON CONFLICT (race_id,horse_id) DO NOTHING;")
                secs = [round(RNG.uniform(22, 26), 2) for _ in range(6)]
                stmts.append(f"INSERT INTO raw.sectional_result (race_id,race_date,race_no,horse_id,horse_name,horse_no,finishing_order,finish_time_raw,section_1_sec,section_2_sec,section_3_sec,section_4_sec,section_5_sec,section_6_sec) VALUES ({q(race_id)},{q(rdate)},{race_no},{q(hid)},{q(hname)},{pos},{q(str(pos))},'1.10.00',{','.join(map(str,secs))}) ON CONFLICT (race_id,horse_id) DO NOTHING;")
            # Pool names/counts must match validate.py HKJC rules:
            # 12 runners -> 1 獨贏 row + 3 位置 rows (horse_no = finish pos here).
            for pool, combo in (("獨贏", "1"), ("位置", "1"), ("位置", "2"), ("位置", "3")):
                stmts.append(f"INSERT INTO raw.dividend (race_id,race_date,race_no,pool,winning_combination,dividend_raw) VALUES ({q(race_id)},{q(rdate)},{race_no},{q(pool)},{q(combo)},'50.00') ON CONFLICT (race_id,pool,winning_combination) DO NOTHING;")
    # Vet incidents before later race days so vet_return has first returns.
    for i, (hid, hname) in enumerate(HORSES[:40]):
        incident = date(2025, 10, 1) + timedelta(days=i * 3)
        race_date = incident + timedelta(days=14)
        detail = VET_DETAILS[i % 4]
        h = hashlib.md5(f"{hid}{incident}{detail}".encode()).hexdigest()
        stmts.append(f"INSERT INTO raw.vet_record (race_date,venue,race_no,horse_no,horse_name,horse_id,incident_date,detail,detail_hash,passed_date) VALUES ({q(race_date)},'ST',1,1,{q(hname)},{q(hid)},{q(incident)},{q(detail)},{q(h)},{q(incident+timedelta(days=7))}) ON CONFLICT DO NOTHING;")
        stmts.append(f"INSERT INTO raw.vet_database (snapshot_date,horse_id,horse_name,incident_date,detail,detail_hash,passed_date) VALUES ('2026-05-01',{q(hid)},{q(hname)},{q(incident)},{q(detail)},{q(h)},{q(incident+timedelta(days=7))}) ON CONFLICT DO NOTHING;")
    stmts.append("COMMIT;")
    return stmts

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--sql", action="store_true")
    args = ap.parse_args(); stmts = build()
    if args.sql:
        print("\n".join(stmts)); return
    import psycopg2
    dsn = os.environ.get("HKJC_DSN", "postgresql://pipeline_user:demo@postgres:5432/hkjc")
    with psycopg2.connect(dsn) as conn:
        with conn.cursor() as cur:
            for s in stmts: cur.execute(s)
    print(f"Demo seed loaded: {len(stmts)} statements, synthetic data only.")

if __name__ == "__main__":
    main()
