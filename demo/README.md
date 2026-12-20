# Demo mode (synthetic data)

Clone-and-run with fully synthetic data. No real HKJC data, no Discord,
no cloud backup. Names are Demo Horse / Demo Jockey / Demo Trainer.

## Steps

```bash
git clone https://github.com/paulchengdatahk/hkjc-horse-racing-data-platform.git
cd hkjc-horse-racing-data-platform
cp .env.demo.example .env
# Edit .env: replace every CHANGE_ME value (keep HKJC_DSN password in sync
# with PIPELINE_DB_PASSWORD). Generate a Fernet key:
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
docker compose up -d --build
docker compose exec airflow-scheduler python /opt/airflow/hkjc/demo/seed_demo.py
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && dbt deps && dbt run && dbt test"
```

Expected: seed loads 36 demo race days, 288 races, 3,456 results;
dbt builds staging and mart models from the synthetic raw tables.

## Explore

- Airflow: http://127.0.0.1:8080 (admin user from .env). The daily DAG
  crawls the live source; leave it paused in demo mode.
- Metabase: http://127.0.0.1:3000. Add the warehouse as a data source:
  host `postgres`, database `hkjc`, user `metabase_reader`.
- React dashboard: `cd dashboard && npm install && npm run dev`, then
  http://127.0.0.1:5173. It renders a bundled snapshot, not the demo DB.

## Reset

> WARNING: `docker compose down -v` permanently deletes the demo
> database volume. Only run it when you want a clean slate.

```bash
docker compose down -v
```
