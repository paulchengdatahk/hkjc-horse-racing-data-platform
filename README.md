# HKJC Horse Racing Data Platform

[![CI](https://github.com/paulchengdatahk/hkjc-horse-racing-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/paulchengdatahk/hkjc-horse-racing-data-platform/actions/workflows/ci.yml)

CI verifies the Docker Compose stack, Airflow DAG, demo seed and dbt run/test on a clean Linux runner on every push.

A daily batch data platform for Hong Kong horse racing: it ingests public race results, dividends, sectional times and veterinary records, then cleans and models them into queryable, auditable analytical data. It is a personal learning and portfolio project running for real on a dedicated Linux machine at home, every night at 23:30 HKT. It is not a tutorial example.

![Overview Dashboard](docs/screenshots/overview.png)

## The short version

- **End-to-end data engineering workflow**: ingestion, raw data retention, loading, dbt modelling, 105 dbt data tests, dashboards, backup and a restore exercise, all running in production. Gaps that are not yet closed are listed in Section 12, not blurred into "planned" or "done".
- **Driven by business questions**: eight analytical questions, six modelled and on dashboards, two available as ad hoc SQL. Completion status is stated plainly below.
- **Every decision has a trade-off**: why batch and not streaming, why raw HTML is retained, why the two veterinary sources stay separate, why the backup identity can create but never read or delete.
- **Reliability, measured**: idempotent re-runs leave row counts unchanged; one restore drill completed with table-by-table reconciliation; failures notify immediately.
- **Security boundary**: this public showcase is fully separate from production: no production database, no secrets, no personal information. The demo database seed is fully synthetic. One deliberate exception, stated plainly: the bundled React dashboard and its screenshots show a real exported snapshot (latest 500 completed races to 2026-12-16, plus draw/vet aggregates) so the presentation layer shows real shapes; it is read-only snapshot data, never a live connection.

This document starts with the overall picture, then goes section by section into implementation detail and design trade-offs. Each section opens with a plain-language summary, so a reader new to this kind of system can follow along.

---

## 1. Project Overview

Race results are scattered across individual race pages. Reading them by hand answers single-race questions, not cross-meeting ones. This platform turns public information into a structured data asset, so cross-meeting analysis becomes a SQL query instead of page-flipping.

The difference from official HKJC information, stated accurately: the official site provides rich lookup and ready-made statistics, including per-race results, jockey and trainer rankings (the race card PDF includes a Last 30 Days view), horse form records, draw statistics, a Stats Centre and a veterinary records database. This project does not replace any of that. It turns the same public information into **structured, queryable, joinable** data, supporting custom time windows, custom groupings and strict pre-race as-of modelling, which fixed-format pages cannot offer.

## 2. Key Features & Data Coverage

Eight business questions and their completion status:

| # | Business question | Data model | Output | Status |
|---|---|---|---|---|
| 1 | Jockey win/place rates, last 30 days | `jockey_form_30d` | Metabase + React | Modelled, on dashboard |
| 2 | Horse recent form, last five runs | `horse_form` | Metabase + React | Modelled, on dashboard |
| 3 | Trainer season win rate, recent place density | `trainer_form` | Metabase + React | Modelled, on dashboard |
| 4 | Draw bias (venue × distance × draw) | `draw_bias` | Metabase + React | Modelled, on dashboard |
| 5 | Venue / distance / going suitability | No dedicated model | Ad hoc SQL | Not modelled |
| 6 | Odds implied probability vs actual win rate | `odds_calibration` | Metabase + React | Modelled, on dashboard |
| 7 | Performance after veterinary incidents | `vet_return` | Metabase + React | Modelled, on dashboard; **no control group yet**, incident horses only, no comparative conclusion |
| 8 | Dividend structure and long-run returns | No dedicated model | Ad hoc SQL | Not modelled |

Data volume as of 2026-12-16: 13,711 races, 171,905 race results, 170,370 sectional rows, 32,777 dividend rows. Dividend data is complete only from September 2024; earlier coverage is partial and analysis must account for that. Race-day veterinary records accumulate forward only and cannot be backfilled; official veterinary database snapshots are stored separately.

## 3. System Architecture

In plain terms: the system is a pipeline. Website data comes in, gets cleaned, gets modelled, and comes out as charts. The diagram is the whole picture; you do not need to memorise it, just know what each box is responsible for.

![System Architecture](docs/diagrams/system_architecture.svg)

Each technology, with the decision and its trade-off:

- **Python ingestion**: requests-first, with an optional Playwright browser fallback when Playwright is installed (it is not in the default image; without it the fallback returns False and the day is recorded failed, not silently skipped). Trade-off: simple and controllable, no heavy crawling framework; the cost is manual parser fixes when page layout changes, mitigated by raw HTML retention and replay.
- **PostgreSQL**: single-machine data volume is small, and relational queries and joins are the core need. Trade-off: no horizontal scaling, in exchange for simplicity and reliability.
- **dbt**: transformation logic is versioned, with tests and documentation alongside the models. Trade-off: a learning curve, in exchange for an auditable modelling process.
- **Airflow**: mature scheduling, retries and branching logic. Trade-off: heavy for a single-machine project, but failure handling comes built in instead of hand-rolled.
- **Metabase**: the daily dashboard, connected with a read-only account. Trade-off: native SQL cards have interaction limits, in exchange for fast charting.
- **React**: a snapshot dashboard for presentation, ten pages with truly linked filters. The data is a validated snapshot and **does not connect to the live database**. It is a portfolio front page, not a public service.
- **Docker Compose**: the whole stack starts with one command. Trade-off: single-machine orchestration, no Kubernetes, because the scale does not need it.
- **Daily batch, no streaming**: results are final only after the race day ends; there is no real-time requirement. Streaming would add failure surface without adding value.

## 4. End-to-End Pipeline Logic

In plain terms: the system starts work once a night, runs a fixed sequence over that day's data, and sends a notification when done. This "scheduled, all at once" pattern is batch processing, the most common pattern in data engineering.

![End-to-End Pipeline](docs/diagrams/pipeline_flow.svg)

The Airflow DAG `hkjc_daily` runs nightly at 23:30 HKT: nine tasks, three branches. The main branch updates the calendar, checks whether it is a race day, ingests and loads, validates, exports Parquet, then runs dbt models and tests. Race-day veterinary records and official veterinary database snapshots are independent branches that run even on non-race days, and their failure does not block race results. Success and failure notify via Discord.

Task dependencies and trigger rules, spelled out because this is easy to misread:

- Main branch: `update_calendar >> check_calendar >> fetch_and_load >> validate >> export_parquet >> dbt_run >> dbt_test`, each step waiting for the previous one to succeed (default trigger rule)
- Independent branches: `update_calendar >> capture_vet_records` and `update_calendar >> capture_vet_database`, both with `trigger_rule=all_done`
- `all_done` means "the upstream task has finished", not "the upstream task succeeded". If the calendar update fails, the veterinary branches still run, so one calendar failure does not lose a whole night of veterinary data
- `check_calendar` is a ShortCircuitOperator with `all_done`: if the calendar update fails, it still makes its judgement. No race day means the rest of the main branch is short-circuited and skipped; a race day means ingestion proceeds. One failed calendar step does not kill the night's results
- The stale-calendar trade-off: with `all_done`, a failed calendar update means `check_calendar` judges from the calendar already in the database. If today's meeting is not in that older calendar, the day is treated as a non-race day and skipped; if it is there, processing continues as normal. This design prevents a calendar fetch failure from blocking the whole night, but it does not guarantee the calendar is current. That is a deliberate, stated trade-off
- The veterinary branches are independent of the race-results branch. Their failure does not block race processing, but is still reported through the task failure callback. It never disappears silently
- Four states, kept distinct: a task has finished (completed, success or failure), a task succeeded, the whole DAG succeeded, and a notification fired. `all_done` guarantees only the first; it never repackages failure as success
- Notifications are callbacks, not tasks: every task carries an `on_failure_callback`, and the DAG carries an `on_success_callback`, both posting to Discord. Because notification is not a task, there is no "successful notification task" that could mask an upstream failure
- DAG run status is determined by leaf tasks. Here the leaves are `dbt_test`, `capture_vet_records` and `capture_vet_database`. If a veterinary branch fails, that leaf task is marked failed, the DAG run is not counted as fully successful, and the failure callback reports which step broke. One exception: `update_calendar` is not a leaf, so if it fails but downstream tasks succeed on existing calendar data, the DAG run can still succeed; the task failure callback still fires

## 5. Crawler & Raw Data Design

In plain terms: ingestion means a program fetching public web pages, like a robot copying them page by page. The point is not copying fast; it is copying politely, and being able to trace mistakes.

- **Discovery**: calendar-driven. Only that day's race pages are fetched; there is no whole-site crawl
- **HTTP handling**: a 10-second pause between race-page requests in the main downloader (the veterinary fetcher uses 4 seconds), requests executed sequentially with no parallel fetching, timeouts and up to five attempts with exponential backoff. Polite requesting that does not overload the source site
- **Raw HTML retained in full**: parser mistakes can be fixed by replay, without re-downloading; questionable numbers can be traced to source. Retention does not prove the parser is correct; correctness is guarded by validation and tests
- **Parsing**: separate BeautifulSoup parsers for results, sectionals, dividends and horse information
- **Validation**: checks run before data reaches the mart. Bad data fails the DAG loudly with a notification instead of quietly producing wrong numbers
- **Idempotency**: row-by-row `INSERT ... ON CONFLICT DO UPDATE` upserts inside one transaction per race day, rollback on failure (no temporary-table staging step). Re-running the same day leaves row counts unchanged, verified by measurement
- **Failure handling**: backoff under rate limiting, task retries after 10 minutes, and ingestion state recording expected versus completed races, so partial success is detectable

Completeness judgement and ingestion state, as actually implemented rather than as intended:

- Expected race count: the first race page is downloaded and the `rt_N` markers in the race-card navigation are counted to determine how many races the day should have. If that fails, races 1 to 14 are probed one by one until a page has no results table. Which method was used is recorded
- Per-race state: `completed` only when the results table is complete; `cancelled` only with explicit cancellation evidence on the page; otherwise `unknown`, with the missing race numbers recorded in an error field, never silently skipped. Withdrawn horses are `withdrawn` rows inside a completed race, a different thing from a cancelled race
- A complete day is defined as `expected == completed + cancelled`, with both sectional times and dividends also complete. Anything less is partial, detectable as such, and never delivered as success
- Revisions: all loading is upsert, so re-running a day overwrites the same primary keys with the latest fetched content and row counts stay flat. Locally retained raw HTML is reused instead of re-downloaded, so later official revisions only appear after a fresh fetch. That is a known limitation; automatic revision tracking is not claimed

## 6. dbt Data Modelling

In plain terms: raw data is unwashed vegetables; modelling is washing, cutting and plating, turning it into ingredients ready to cook with. dbt manages that process so every step is recorded and tested.

![dbt Lineage](docs/diagrams/dbt_lineage.svg)

Three layers: raw, staging, mart. The central fact table `fact_race_result` (one row per horse per race) comes from `stg_cleaned_race_data`, which joins results, sectional times and horse information. Dimension tables cover race, horse, jockey and trainer. Analytical marts are `race_summary` (one row per race), `jockey_form_30d`, `horse_form`, `trainer_form`, `draw_bias`, `odds_calibration` and `vet_return`.

Modelling rules that matter: form tables are strictly as-of, using only data known before the race, never mixing in that day's results, to avoid data leakage. Draw bias groups by venue × distance × draw over the last three seasons, flagging cells with fewer than 30 runner observations as low-sample groups. Odds calibration uses seven odds bands over the complete-coverage period from September 2024. Veterinary return keeps race-day records and the official database as two separate sources, never merged, because the official database skews towards active horses and carries survivorship bias.

Grain, window and as-of definition for the main marts:

| Model | Grain (one row is) | Window | As-of definition |
|---|---|---|---|
| `jockey_form_30d` | One jockey × one race date | 30 days before the race date, `[as_of - 30 days, as_of)` | That day's results excluded; each race date uses the state known before it |
| `horse_form` | One horse × one race date | All completed runs before the race, last five finishing positions | Only runs before `as_of`; that day and later excluded |
| `trainer_form` | One trainer × one race date | Season to date `[1 September season start, as_of)`, plus last 30 days | That day's results excluded; only trainers with runners that day have a row, so queries take each trainer's latest row |
| `draw_bias` | Venue × distance × draw | Last three racing seasons | Aggregate statistic, not a pre-race state table; fewer than 30 runner observations flagged low-sample |
| `odds_calibration` | One odds band (seven total) | Complete-coverage period from 2024-09-01 | Aggregate statistic on final win odds `win_odds`; implied probability is the average of `1 / win_odds`, with no overround normalization |
| `vet_return` | Source × incident category | First completed start after the incident | Two sources computed separately, never merged; no control group yet |

Odds calibration sample sizes, in runner observations per band: 1–2: 240; 2–3: 735; 3–5: 2,242; 5–10: 5,094; 10–20: 5,899; 20–50: 5,733; 50+: 4,709. Confidence intervals are not computed, a known limitation, so gaps in small-sample bands should not be over-interpreted. All four newer marts in the lineage diagram (`trainer_form`, `draw_bias`, `odds_calibration`, `vet_return`) are implemented, shown as solid lines. The 105 data tests are the current `dbt test` execution count, excluding other validator checks.

## 7. Data Quality & Reliability

In plain terms: data that is wrong without saying so is the dangerous kind. This section is about making errors fail loudly instead of quietly handing you wrong numbers.

- **105 dbt data tests** run automatically after every modelling run; failure fails the DAG
- Incremental loading with idempotency, verified by re-runs with identical row counts
- Incremental window trade-off: `fact_race_result` merges over a 7-day lookback; `jockey_form_30d` uses a 37-day source window (30-day form plus buffer); `trainer_form` reads 372 days of source because its counts are season-to-date from 1 September; `horse_form` reads each in-window horse's full history because last-five-runs has no time bound. Windows differ per mart, sized to each calculation. Official revisions inside a window are absorbed; historical revisions outside it are not guaranteed to be captured and need a full refresh or backfill. The 7-day window is an engineering trade-off, not a promise that every historical revision lands
- Calendar-driven scheduling: non-race days skip race ingestion automatically
- Known gaps, stated: validator ID-null checks and parser regression fixtures are the next hardening step. Until they exist, comprehensive coverage is not claimed

## 8. Orchestration & Monitoring

In plain terms: scheduling is an alarm clock plus a checklist. What runs when, and what happens on failure, is written down in advance instead of remembered by a human.

Airflow runs nightly at 23:30 HKT. Retry policy follows failure type: ingestion tasks retry after 10 minutes to let the source site cool down; modelling tasks are not blindly retried, because a deterministic transformation error will not fix itself. Discord notifies on success and failure via callbacks. Known gap: a dead man's switch, the reverse monitoring that alarms when no message arrives, is not built yet. It is backlog, and its existence is not claimed.

## 9. Backup & Disaster Recovery

In plain terms: a backup is not proven by having a copy. It is proven by restoring from it. This section is about that verification.

Nightly local backup with checksum, retained 14 days. An off-site cloud copy keeps the live version 35 days and superseded versions a further 7 days. The production machine's cloud identity has create-only permissions: it cannot list, read or delete existing backup objects, and an IAM condition restricts it to the expected backup filenames. Even a compromised production machine cannot read or destroy the off-site backups. Restore requires the owner's account with two-factor authentication, deliberately inconvenient, because it is the last line of defence.

A restore drill has been completed **once** (2026-12-19): download from cloud, checksum verification, restore into a temporary database, table-by-table counts matching production. Periodic drills are not yet established and are not claimed as routine.

## 10. Security & Deployment

In plain terms: what is shown publicly and what runs for real live on opposite sides of a wall, and the public side holds nothing sensitive. This section is about where that wall stands.

- Production and showcase are fully separate: this repository has fresh history, files admitted one by one from a whitelist after review, verified clean by a secret-scanning tool with zero findings
- Service ports bind to localhost and the encrypted tunnel interface only, never the home LAN, never the internet. No router port forwarding
- Remote access goes through an encrypted tunnel with device approval and one-way access control: the production machine cannot connect back into the development machine. SSH accepts key login only
- Database identities are separated: scheduler, pipeline, dashboard application and dashboard read-only each have their own account, and the dashboard reads through the read-only one
- Secrets travel only through environment variables, never into code, never into Git
- No cloud-hosted production compute or managed data platform. Cloud storage is used exclusively for off-site backups

## 11. Analytics & Data Consumption

In plain terms: modelled data only becomes valuable when it turns into charts a person can read. This is the last mile.

The Metabase flagship dashboard has eight cards: latest race day, jockey form, horse form, data freshness, trainer form, draw bias, odds calibration and veterinary return, with a venue filter on the draw card.

![Draw Bias](docs/screenshots/draw.png)
![Odds Calibration](docs/screenshots/odds.png)
![Pipeline](docs/screenshots/pipeline.png)

The React snapshot dashboard has ten pages with truly linked filters. Its data is a validated snapshot, not a live database connection, and its purpose is presentation. Parquet export supports ad hoc analysis.

One honest finding from odds calibration: across the seven odds bands, observed win rates were below the corresponding un-normalized implied probabilities, consistent with the expected effect of pari-mutuel takeout. That comparison alone does not prove the entire gap is caused by takeout, and no systematic market inefficiency was identified in this analysis. This project does not provide betting advice.

## Findings from the data

Three findings from the modelled questions, each with its limit stated.

**No odds band beats its market price.** From September 2024, across 24,652 runners, actual win rate sits below un-normalised implied probability in all seven bands, for example 52.9 percent against 64.1 percent for odds under 2. The relative gap is widest at the longest odds: the 50-plus band won 0.72 percent against 1.21 percent implied, a ratio of 0.60, compared with 0.89 for the 2 to 3 band. Limit: implied probability is not normalised race by race, so this shows no naive value and a longshot pattern, not a full calibration test.

**Inner draws win more at the main sprint distances.** Over the last three seasons at Sha Tin over 1200 metres, draws 1 to 4 won 10.9 percent (196 from 1,796 runners) against 6.4 percent for draws 9 and wider (126 from 1,968). Happy Valley over 1200 metres shows a similar gap, 10.9 percent against 5.8 percent. Limit: these are raw rates, not adjusted for field size or horse quality. Outer draws only occur in larger fields, so the raw gap overstates the pure draw effect.

**First start back varies sharply by incident type.** Injury returns won least in both sources, 2.3 percent (1 from 44) and 4.2 percent (5 from 119). Bleeding returns won 5.3 and 6.2 percent, while lameness and surgery returns won around 8 percent in both sources. Limit: no matched control group and no market expectation yet, sample sizes are small, and the two sources may overlap. This describes the incident groups only and does not prove the incident caused the rate.

## 12. Limitations & Future Improvements

In plain terms: what is not done yet, and what is deliberately not done, are two different lists. Both are here.

- Historical results-only backfill is supported by season, but it is not a full historical pipeline: sectional, dividend, horse-info and veterinary data are skipped in that mode, and older page layouts still need month-by-month reconciliation
- Veterinary return has no control group yet; `trainer_form` queries must take each trainer's latest row, and the formal fix is an all-trainers × every-race-date snapshot
- Venue suitability and dividend structure are not modelled, ad hoc SQL only
- Dead man's switch and reboot-recovery testing are not yet done
- Data collection terms are not fully resolved and no official permission is claimed; the project is for learning only, not a commercial service
- No streaming, no cloud compute, no enterprise multi-environment setup. These are deliberate scope decisions for this workload, not unfinished work

## 13. Reproduction Guide

In plain terms: follow these steps and your own machine can run the whole flow once, using synthetic fake data. No real data needed.

The showcase includes synthetic demo data (36 race days, 288 races, 3,456 results, all invented names), enough to exercise the modelling flow without real data. CI verifies these steps on a clean Linux runner on every push (see badge above).

```bash
git clone https://github.com/paulchengdatahk/hkjc-horse-racing-data-platform.git
```

```bash
cd hkjc-horse-racing-data-platform
```

```bash
cp .env.demo.example .env
```

Edit `.env` and replace every CHANGE_ME with your own passwords. Two values need care: `AIRFLOW_FERNET_KEY` must be a real Fernet key (generate one with `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`; an arbitrary password will not work, and changing it later makes previously encrypted values unreadable), and the password inside `HKJC_DSN` must match `PIPELINE_DB_PASSWORD` exactly. Avoid `@ : / '` characters in passwords, which break DSN parsing. Leave Discord and backup settings empty and they are skipped automatically. The DAG is created paused in this showcase stack, so a fresh clone never crawls HKJC on its own; unpause it in Airflow only if you deliberately want live ingestion.

Airflow runs as its image user; logs, dbt output and pipeline data live in named Docker volumes, so no host directory permissions need fixing on Linux or macOS.

```bash
docker compose up -d --build
```

```bash
docker compose exec airflow-scheduler \
  python /opt/airflow/hkjc/demo/seed_demo.py
```

```bash
docker compose exec airflow-scheduler \
  bash -c "cd /opt/airflow/dbt && dbt deps && dbt run && dbt test"
```

Interfaces: Airflow at http://127.0.0.1:8080, Metabase at http://127.0.0.1:3000, and React via `cd dashboard && npm install && npm run dev`, then http://127.0.0.1:5173. The React dashboard is a bundled snapshot and does not connect to the demo database.

### Historical results-only backfill

To load one historical racing season's race results without sectional, dividend, horse-info or veterinary pages:

```bash
docker compose exec airflow-scheduler \
  python /opt/airflow/hkjc/backfill.py --season 2009-2010 --results-only
```

A season means 1 September of the first year through 31 July of the second year, inclusive; the two years must be consecutive. The command discovers race days from the monthly calendars, then loads only `raw.racing_calendar`, `raw.race` and `raw.race_result`. Completion for this narrower scope is stored in `ops.ingestion_state.results_status`; the full-pipeline `status` remains `partial` until sectional and dividend data are also loaded, so results-only completion never masquerades as full completion.

Validation is fail-loud and transactional per race day: horse IDs and horse/jockey/trainer names are required for completed runners, duplicate `(race_id, horse_id)` keys reject the day, and parsed runner counts are reconciled against the database before commit. Historical jockey/trainer IDs may be NULL when HKJC no longer links a retired person's profile, but the name must still be present; ID-null counts are recorded per day. A calendar day with no result table is treated as cancelled only when the page contains explicit cancellation evidence. Absence alone leaves the day `partial` and resumable, never silently cancelled.

Raw backfill and mart backfill are one operation. Incremental mart models normally merge only a rolling recent window, so historical raw rows stay out of the mart until the same window is merged explicitly. After loading the 2009-2010 season into raw into a warehouse whose mart does not yet contain later rows that depend on it, for example:

```bash
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && \
  dbt run --select dim_race fact_race_result race_summary \
    --vars '{\"backfill_start\": \"2009-09-01\", \"backfill_end\": \"2010-07-31\"}' && \
  dbt run --select horse_form jockey_form_30d trainer_form \
    --vars '{\"backfill_start\": \"2009-09-01\", \"backfill_end\": \"2010-07-31\"}' && \
  dbt test"
```

The form window extends to the end of that racing season (31 July 2010), not just past the raw window: trainer season-to-date counts and horse last-five-runs for every later date in the season depend on the backfilled runs, and horse form has no time bound at all. If you insert history before dates already in the mart, a bounded window that stops early leaves later form rows stale; extend the form window to the season end at minimum, and prefer `dbt run --full-refresh --select horse_form jockey_form_30d trainer_form` when in doubt. The two-month extension used in an earlier version of this guide was not sufficient in general. Both vars must be passed together as `YYYY-MM-DD` dates; a partial or reversed window fails at compile time rather than falling back silently. With no vars, daily incremental behaviour is unchanged, and re-running the same bounded window is idempotent. Table-materialised models (`dim_horse`, `dim_jockey`, `dim_trainer`, `draw_bias`, `odds_calibration`, `vet_return`) need no window, but the `--select` commands above do not run them; run a plain `dbt run` afterwards to rebuild them. This is tested behaviour, not a claim that every historical HKJC layout is bug-free; reconcile each month before trusting a full season.

> Warning: `docker compose down -v` permanently deletes all named volumes: the database, retained raw HTML, exports and Airflow logs. Run it only when you intend to start from zero.

---

## Honest disclosure

A personal learning and portfolio project. Data comes from public web pages and is used for learning only. No betting advice, no commercial service. Development was AI-assisted; the architecture, specifications, verification standards and operations are the author's. This public version contains no production database, no secrets and no personal information; the demo seed is synthetic, and the only real data present is the read-only React dashboard snapshot and screenshots described in the security boundary above.

## Author

Paul Cheng, Hong Kong data analyst. This project is the record of starting from business questions, designing the specifications and verification standards myself, and building, step by step, a system that runs for real.
