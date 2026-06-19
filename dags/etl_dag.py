from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.hooks.base import BaseHook
from datetime import datetime, timedelta
import psycopg2
import boto3
from botocore.client import Config
import pandas as pd

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def get_minio_client():
    return boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin123",
        config=Config(signature_version="s3v4"),
    )

def check_bronze_data(**context):
    """Data quality check: confirm bronze files exist for this date."""
    ds = context["ds"]
    year, month, day = ds.split("-")
    s3 = get_minio_client()
    prefix = f"events/year={year}/month={month}/day={day}/"
    response = s3.list_objects_v2(Bucket="bronze", Prefix=prefix)
    count = response.get("KeyCount", 0)
    if count == 0:
        raise ValueError(f"No bronze data found for {ds}!")
    print(f"Bronze check passed: {count} file(s) found for {ds}")

def check_silver_data(**context):
    """Data quality check: confirm silver Parquet files exist."""
    ds = context["ds"]
    year, month, day = ds.split("-")
    s3 = get_minio_client()
    prefix = f"events/year={year}/month={month}/day={day}/"
    response = s3.list_objects_v2(Bucket="silver", Prefix=prefix)
    count = response.get("KeyCount", 0)
    if count == 0:
        raise ValueError(f"Silver layer empty for {ds}!")
    print(f"Silver check passed: {count} parquet file(s) for {ds}")

def load_to_postgres(**context):
    """Load gold layer data into PostgreSQL."""
    ds = context["ds"]
    year, month, day = ds.split("-")

    import pyarrow.parquet as pq
    import pyarrow.fs as pafs

    conn = psycopg2.connect(
        host="postgres", database="airflow",
        user="airflow", password="airflow"
    )
    cur = conn.cursor()

    # Create tables if not exist
    cur.execute("""
        CREATE TABLE IF NOT EXISTS daily_metrics (
            execution_date DATE PRIMARY KEY,
            daily_active_users BIGINT,
            total_revenue FLOAT,
            total_events BIGINT
        );
        CREATE TABLE IF NOT EXISTS revenue_by_product (
            execution_date DATE,
            product TEXT,
            total_revenue FLOAT,
            purchase_count BIGINT,
            PRIMARY KEY (execution_date, product)
        );
        CREATE TABLE IF NOT EXISTS events_by_type (
            execution_date DATE,
            event_type TEXT,
            event_count BIGINT,
            PRIMARY KEY (execution_date, event_type)
        );
        CREATE TABLE IF NOT EXISTS top_countries (
            execution_date DATE,
            country TEXT,
            users BIGINT,
            PRIMARY KEY (execution_date, country)
        );
    """)

    # Use boto3 + pyarrow to read gold parquet
    s3 = get_minio_client()

    def read_gold_parquet(subpath):
        """Download and read a gold parquet partition."""
        prefix = f"year={year}/month={month}/day={day}/{subpath}/"
        objs = s3.list_objects_v2(Bucket="gold", Prefix=prefix).get("Contents", [])
        dfs = []
        for obj in objs:
            if obj["Key"].endswith(".parquet"):
                buf = s3.get_object(Bucket="gold", Key=obj["Key"])["Body"].read()
                import io
                import pandas as pd
                dfs.append(pd.read_parquet(io.BytesIO(buf)))
        return pd.concat(dfs) if dfs else pd.DataFrame()

    # Load events_by_type
    df_evt = read_gold_parquet("events_by_type")
    if not df_evt.empty:
        cur.execute("DELETE FROM events_by_type WHERE execution_date = %s", (ds,))
        for _, row in df_evt.iterrows():
            cur.execute(
                "INSERT INTO events_by_type VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                (ds, row["event_type"], int(row["event_count"]))
            )

    # Load revenue_by_product
    df_rev = read_gold_parquet("revenue_by_product")
    if not df_rev.empty:
        cur.execute("DELETE FROM revenue_by_product WHERE execution_date = %s", (ds,))
        for _, row in df_rev.iterrows():
            cur.execute(
                "INSERT INTO revenue_by_product VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (ds, row["product"], float(row["total_revenue"]), int(row["purchase_count"]))
            )

    conn.commit()
    cur.close()
    conn.close()
    print(f"Postgres load complete for {ds}")

with DAG(
    dag_id="batch_etl_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "batch"],
) as dag:

    check_bronze = PythonOperator(
        task_id="check_bronze_data",
        python_callable=check_bronze_data,
    )

    spark_etl = SparkSubmitOperator(
        task_id="run_spark_etl",
        application="/opt/airflow/spark_jobs/etl_job.py",
        conn_id="spark_default",
        application_args=["{{ ds }}"],
        conf={
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": "minioadmin",
            "spark.hadoop.fs.s3a.secret.key": "minioadmin123",
            "spark.hadoop.fs.s3a.path.style.access": "true",
        },
        packages="org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262",
    )

    check_silver = PythonOperator(
        task_id="check_silver_data",
        python_callable=check_silver_data,
    )

    load_postgres = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
    )

    # Define task order
    check_bronze >> spark_etl >> check_silver >> load_postgres