# DST Airflow Project

This project is a complete local setup with Airflow and PostgreSQL in Docker.

It creates two PostgreSQL tables:

- `public.dst_start`
- `public.dst_end`

Each table contains one seeded row with `id = 1`, and the DAG updates that row once per year with the exact DST transition timestamp for `America/New_York`.

## Project files

- `docker-compose.yaml`
- `Dockerfile`
- `sql/init/001_create_dst_tables.sql`
- `dags/dst_transition_refresh_dag.py`

## Start the project

From this folder:

```powershell
docker compose up airflow-init
docker compose up -d
```

Airflow UI:

- URL: `http://localhost:8080`
- Username: `admin`
- Password: `admin`

## Trigger the DAG manually

```powershell
docker compose exec airflow-webserver airflow dags list
docker compose exec airflow-webserver airflow dags trigger dst_transition_refresh
docker compose exec airflow-webserver airflow dags list-runs -d dst_transition_refresh
```

## Check the tables

```powershell
docker compose exec postgres psql -U airflow -d airflow -c "SELECT * FROM public.dst_start;"
docker compose exec postgres psql -U airflow -d airflow -c "SELECT * FROM public.dst_end;"
```

## Default settings

- `DST_POSTGRES_CONN_ID=dst_metadata_db`
- `DST_START_TABLE=public.dst_start`
- `DST_END_TABLE=public.dst_end`
- `DST_TIMESTAMP_COLUMN=transition_utc`
- `DST_ROW_ID=1`
- `DST_TIMEZONE=America/New_York`

## Expected 2026 values

- DST start: `2026-03-08 07:00:00+00`
- DST end: `2026-11-01 06:00:00+00`
