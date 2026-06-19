# Batch ETL Pipeline — Spark, Airflow, and MinIO

An end-to-end, orchestrated batch ETL pipeline that processes raw event data through a Medallion (Bronze/Silver/Gold) architecture using Apache Spark for transformation, Apache Airflow for orchestration, MinIO as an S3-compatible data lake, PostgreSQL as the data warehouse, and Streamlit for visualization.

## Architecture

```
Data Generator → MinIO Bronze → PySpark (transform) → MinIO Silver → PySpark (aggregate) → MinIO Gold → PostgreSQL → Streamlit
                                          ▲
                                    Airflow DAG (orchestrates every step daily, idempotently)
```

| Layer | Format | Purpose |
|---|---|---|
| **Bronze** | Raw JSON | Unaltered landing zone for synthetic event data |
| **Silver** | Parquet, partitioned by `year/month/day` | Cleaned, type-cast, deduplicated, enriched data |
| **Gold** | Parquet | Business-level aggregates (DAU, revenue by product, top countries, hourly traffic) |
| **PostgreSQL** | Relational tables | Final data mart queried by the dashboard |

## Tech Stack

- **Apache Airflow 2.8.1** — workflow orchestration, daily schedule, data quality checks
- **Apache Spark 3.5.3** — distributed transformation and aggregation (standalone cluster: 1 master, 1 worker)
- **MinIO** — S3-compatible object storage implementing the data lake
- **PostgreSQL 15** — data warehouse for the Gold layer
- **Streamlit** — dashboard for visualizing key metrics
- **Docker Compose** — single-command orchestration of the entire stack

## Prerequisites

- Docker Desktop installed and running
- Python 3.10+ (for running the data generator script from the host)
- ~10 GB free disk space (Spark, Airflow, and supporting images)
- A reasonably stable internet connection for the first-time image/dependency build (see [Known Issues](#known-issues--workarounds) below if your connection is slow)

## Project Structure

```
etl-pipeline/
├── docker-compose.yml          # Defines and wires up every service
├── .env                        # Environment variables (credentials, ports)
├── airflow/
│   ├── Dockerfile              # Custom Airflow image: adds Java, Spark client, Python deps
│   └── spark-3.5.3-bin-hadoop3.tgz   # Pre-downloaded Spark client binary (see note below)
├── dags/
│   └── etl_dag.py              # Airflow DAG: orchestrates bronze → silver → gold → postgres
├── spark_jobs/
│   └── etl_job.py              # PySpark job: extract, transform, aggregate
├── scripts/
│   └── generate_data.py        # Generates 1M+ synthetic events into MinIO bronze
├── streamlit/
│   └── app.py                  # Dashboard reading from PostgreSQL
└── logs/                       # Airflow task logs (auto-created)
```

## Setup and First Run

### 1. Download the Spark client binary manually

Due to slow/unstable connections inside the Docker build sandbox, the Spark client tarball is downloaded **once, manually, via browser** rather than during the Docker build (see [Known Issues](#known-issues--workarounds)).

Download this file:
```
https://archive.apache.org/dist/spark/spark-3.5.3/spark-3.5.3-bin-hadoop3.tgz
```

Place it at:
```
etl-pipeline/airflow/spark-3.5.3-bin-hadoop3.tgz
```

### 2. Build and start the stack

```bash
docker-compose build
docker-compose up -d
```

First build takes 10–20 minutes (installing Java, copying the Spark client, installing Python packages). Subsequent starts are fast since images are cached.

### 3. Verify all services are healthy

```bash
docker-compose ps
```

Confirm `postgres`, `minio`, and `spark-master` show `(healthy)`, and `airflow-webserver` / `airflow-scheduler` show `(healthy)` within 1–3 minutes of startup.

### 4. Generate synthetic data into the Bronze layer

```bash
pip install boto3
python scripts/generate_data.py
```

This creates ~1 million events spread across the last 7 days and uploads them as newline-delimited JSON into the `bronze` bucket in MinIO, auto-creating the `bronze`, `silver`, and `gold` buckets if they don't already exist.

### 5. Configure the Airflow Spark connection

In the Airflow UI (`http://localhost:8080`, login `admin`/`admin`):

1. Go to **Admin → Connections → +**
2. **Connection Id**: `spark_default`
3. **Connection Type**: `Spark`
4. **Host**: `spark://spark-master`
5. **Port**: `7077`
6. Click **Save**

This step is required once per fresh Postgres volume — if you `docker-compose down -v` (removing volumes), you'll need to recreate it.

### 6. Trigger the pipeline

In the Airflow UI, find `batch_etl_pipeline`, confirm it's unpaused, and click the play button (▶) → **Trigger DAG**.

## Accessing the Services

| Service | URL | Credentials |
|---|---|---|
| Airflow UI | http://localhost:8080 | `admin` / `admin` |
| MinIO Console | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| Spark Master UI | http://localhost:8090 | — |
| Streamlit Dashboard | http://localhost:8501 | — |
| PostgreSQL | `localhost:5432` | `airflow` / `airflow`, db `airflow` |

## The DAG

`batch_etl_pipeline` runs daily (`@daily`) and consists of four tasks:

1. **`check_bronze_data`** — data quality check confirming raw files exist in MinIO for the target date
2. **`run_spark_etl`** — `SparkSubmitOperator` triggers the PySpark job, which reads bronze, cleans/transforms into Silver (partitioned Parquet), then reads Silver back and aggregates into Gold (DAU, revenue by product, events by type, top countries, hourly traffic)
3. **`check_silver_data`** — data quality check confirming the Silver Parquet partition was written successfully
4. **`load_to_postgres`** — reads Gold Parquet files from MinIO and upserts them into PostgreSQL tables, deleting any existing rows for that date first to guarantee idempotency

The DAG supports backfills via `{{ ds }}` templating — trigger it for any date with corresponding bronze data to reprocess that day independently.

## Idempotency

Re-running the DAG for the same date does not create duplicate data:
- Spark writes to Silver/Gold using `mode("overwrite")`, replacing only that date's partition
- The Postgres load task issues a `DELETE WHERE execution_date = ...` before inserting, so reruns replace rather than duplicate rows

## Author 
Sunkara Sowmya