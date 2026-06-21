# Scalable Batch Analytics Pipeline

A production-style batch analytics project using **PySpark**, **Parquet**, **dbt**, and **Apache Airflow**.

## Architecture

```text
Raw CSV Dataset
      |
      v
PySpark Incremental Processing
      |
      v
Bronze -> Silver -> Gold Parquet Storage
      |
      v
dbt Staging and Incremental Mart Models
      |
      v
Airflow Scheduling and Validation
      |
      v
Analytics Tables
```

## Features

- **Partitioning:** Bronze and Silver data are partitioned by year, month, and event date. Gold data is partitioned by event date.
- **Incremental processing:** A JSON high-watermark checkpoint filters each run to records newer than the last successful event timestamp.
- **Logging:** Console and rotating file logs are written to `logs/batch_pipeline.log`.
- **Validation:** Row count, uniqueness, required keys, valid event types, and non-negative amounts.
- **Orchestration:** Airflow DAG with Spark and dbt TaskGroups, retries, timeout, daily scheduling, and single active run.
- **Medallion architecture:** Raw records land in Bronze, cleaned records move to Silver, and aggregated analytics are written to Gold.
- **dbt modeling:** Staging view and incremental daily metrics fact table with schema tests.
- **Reports:** JSON reports describe validation results, counts, checkpoints, and run duration.

## Project Structure

```text
airflow/dags/                     Airflow DAG
spark/jobs/batch_pipeline.py      PySpark pipeline
spark/common/                     Logging and validation utilities
dbt/models/                       dbt staging and mart models
data/raw/                         Input data
data/lake/bronze|silver|gold/     Medallion storage
state/                            Incremental checkpoint
reports/                          Run and validation reports
tests/                            PySpark validation tests
```

## Run Locally

Java 17 and Python 3.10+ are recommended.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
make run
make test
make dbt
```

Windows PowerShell:

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python -m spark.jobs.batch_pipeline
pytest -q
cd dbt
dbt build --profiles-dir .
```

## Run Airflow

```bash
docker compose up
```

Open `http://localhost:8080` and enable `scalable_batch_analytics_pipeline`.

## Incremental Behavior

The first successful run writes the maximum `event_ts` to:

```text
state/events_checkpoint.json
```

Later runs load only records with a newer timestamp. The checkpoint is updated only after Bronze, Silver, Gold, and validation complete successfully.

## Output Tables

- `data/lake/bronze/events`
- `data/lake/silver/events`
- `data/lake/gold/daily_event_metrics`
- `data/analytics.duckdb` after dbt executes

## Production Extensions

For cloud deployment, replace local paths with S3, ADLS, or GCS; use a metastore/catalog; store checkpoints in a transactional table; send logs and metrics to a monitoring platform; and use Delta Lake when ACID merges and time travel are required.


## Included Local Reference Runner

When PySpark is unavailable, run:

```bash
python scripts/local_reference_runner.py
```

This dependency-light runner verifies the same checkpoint, partitioning, Bronze/Silver/Gold flow, validation, logging, and reporting semantics. It writes `*_reference` JSONL outputs rather than Parquet. The production pipeline remains `spark/jobs/batch_pipeline.py` and writes partitioned Parquet through PySpark.
