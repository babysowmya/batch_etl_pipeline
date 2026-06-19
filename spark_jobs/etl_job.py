from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
import sys

def create_spark_session():
    return SparkSession.builder \
        .appName("ETL Pipeline") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
        .getOrCreate()

def extract(spark, execution_date):
    """Read raw JSON from bronze layer for a specific date."""
    year, month, day = execution_date.split("-")
    path = f"s3a://bronze/events/year={year}/month={month}/day={day}/*.json"
    print(f"Reading from: {path}")

    schema = StructType([
        StructField("event_id", StringType()),
        StructField("user_id", StringType()),
        StructField("event_type", StringType()),
        StructField("product", StringType()),
        StructField("page", StringType()),
        StructField("amount", DoubleType()),
        StructField("timestamp", StringType()),
        StructField("session_id", StringType()),
        StructField("country", StringType()),
    ])
    return spark.read.schema(schema).json(path)

def transform_to_silver(df, execution_date):
    """Clean and enrich data → silver layer."""
    year, month, day = execution_date.split("-")

    return df \
        .filter(F.col("event_id").isNotNull()) \
        .filter(F.col("user_id").isNotNull()) \
        .withColumn("timestamp", F.to_timestamp("timestamp")) \
        .withColumn("amount", F.when(F.col("amount").isNull(), 0.0).otherwise(F.col("amount"))) \
        .withColumn("product", F.when(F.col("product").isNull(), "unknown").otherwise(F.col("product"))) \
        .withColumn("hour_of_day", F.hour("timestamp")) \
        .withColumn("is_purchase", (F.col("event_type") == "purchase").cast("int")) \
        .withColumn("year", F.lit(year)) \
        .withColumn("month", F.lit(month)) \
        .withColumn("day", F.lit(day)) \
        .dropDuplicates(["event_id"])

def load_silver(silver_df, execution_date):
    """Write cleaned data to silver layer, partitioned by date."""
    year, month, day = execution_date.split("-")
    path = f"s3a://silver/events/year={year}/month={month}/day={day}"
    silver_df.write.mode("overwrite").parquet(path)
    print(f"Silver written: {path}, rows: {silver_df.count()}")
    return silver_df.count()

def transform_to_gold(spark, execution_date):
    """Aggregate silver → gold layer metrics."""
    year, month, day = execution_date.split("-")
    path = f"s3a://silver/events/year={year}/month={month}/day={day}"
    silver_df = spark.read.parquet(path)

    # Daily Active Users
    dau = silver_df.agg(F.countDistinct("user_id").alias("daily_active_users")).collect()[0][0]

    # Events by type
    events_by_type = silver_df.groupBy("event_type") \
        .agg(F.count("*").alias("event_count"))

    # Revenue by product
    revenue_by_product = silver_df.filter(F.col("event_type") == "purchase") \
        .groupBy("product") \
        .agg(
            F.sum("amount").alias("total_revenue"),
            F.count("*").alias("purchase_count")
        ).orderBy(F.desc("total_revenue"))

    # Top countries
    top_countries = silver_df.groupBy("country") \
        .agg(F.countDistinct("user_id").alias("users")) \
        .orderBy(F.desc("users"))

    # Hourly traffic
    hourly = silver_df.groupBy("hour_of_day") \
        .agg(F.count("*").alias("events")) \
        .orderBy("hour_of_day")

    # Add date columns to all
    date_cols = {"execution_date": execution_date, "dau": dau}

    gold_path = f"s3a://gold/year={year}/month={month}/day={day}"

    events_by_type.withColumn("execution_date", F.lit(execution_date)) \
        .withColumn("dau", F.lit(dau)) \
        .write.mode("overwrite").parquet(f"{gold_path}/events_by_type")

    revenue_by_product.withColumn("execution_date", F.lit(execution_date)) \
        .write.mode("overwrite").parquet(f"{gold_path}/revenue_by_product")

    top_countries.withColumn("execution_date", F.lit(execution_date)) \
        .write.mode("overwrite").parquet(f"{gold_path}/top_countries")

    hourly.withColumn("execution_date", F.lit(execution_date)) \
        .write.mode("overwrite").parquet(f"{gold_path}/hourly_traffic")

    print(f"Gold written: {gold_path}")
    return silver_df.count()

def main():
    execution_date = sys.argv[1] if len(sys.argv) > 1 else "2024-01-01"
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    raw_df = extract(spark, execution_date)
    silver_df = transform_to_silver(raw_df, execution_date)
    silver_count = load_silver(silver_df, execution_date)
    gold_count = transform_to_gold(spark, execution_date)

    print(f"Pipeline done. Silver rows: {silver_count}")
    spark.stop()

if __name__ == "__main__":
    main()