import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, row_number, to_date, to_timestamp, when
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
from pyspark.sql.window import Window

TX_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("merchant_id", StringType(), False),
    StructField("merchant_category", StringType(), True),
    StructField("country", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("event_timestamp", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("currency", StringType(), True),
    StructField("foreign_txn", IntegerType(), True),
    StructField("ip_risk_score", DoubleType(), True),
    StructField("velocity_10m", IntegerType(), True),
])


def build_spark() -> SparkSession:
    endpoint = os.getenv("S3_ENDPOINT", "http://rustfs:9000")
    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    return (
        SparkSession.builder.appName("FraudSilverTransform")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.timeout", "5000")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "5000")
        .config("spark.hadoop.fs.s3a.attempts.maximum", "2")
        .config("spark.hadoop.fs.s3a.retry.interval", "1000")
        .getOrCreate()
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--target-date", required=True, help="YYYY-MM-DD")
    args = parser.parse_args()

    spark = build_spark()
    bucket = os.getenv("BUCKET_NAME", "fraud-lakehouse")
    bronze_path = f"s3a://{bucket}/bronze/transactions"
    silver_path = f"s3a://{bucket}/silver/transactions"

    raw_df = spark.read.parquet(bronze_path)

    parsed_df = (
        raw_df.withColumn("payload", from_json(col("raw_json"), TX_SCHEMA))
        .select(
            col("payload.transaction_id").alias("transaction_id"),
            col("payload.user_id").alias("user_id"),
            col("payload.merchant_id").alias("merchant_id"),
            col("payload.merchant_category").alias("merchant_category"),
            col("payload.country").alias("country"),
            col("payload.channel").alias("channel"),
            to_timestamp(col("payload.event_timestamp")).alias("event_ts"),
            col("ingested_at"),
            col("payload.amount").alias("amount"),
            col("payload.currency").alias("currency"),
            col("payload.foreign_txn").alias("foreign_txn"),
            col("payload.ip_risk_score").alias("ip_risk_score"),
            col("payload.velocity_10m").alias("velocity_10m"),
        )
        .withColumn("event_date", to_date(col("event_ts")))
        .filter(col("event_date") == args.target_date)
        .filter(
            col("transaction_id").isNotNull()
            & col("user_id").isNotNull()
            & col("event_ts").isNotNull()
            & col("amount").isNotNull()
        )
        .filter((col("amount") > 0) & (col("amount") <= 100000))
        .filter((col("ip_risk_score") >= 0.0) & (col("ip_risk_score") <= 1.0))
        .withColumn(
            "risk_tier",
            when(
                (col("amount") >= 600.0) & ((col("ip_risk_score") >= 0.7) | (col("velocity_10m") >= 5)),
                "HIGH_RISK",
            )
            .when((col("amount") >= 300.0) | (col("ip_risk_score") >= 0.5) | (col("foreign_txn") == 1), "MEDIUM_RISK")
            .otherwise("LOW_RISK"),
        )
    )

    dedup_window = Window.partitionBy("transaction_id").orderBy(col("ingested_at").desc())
    silver_df = (
        parsed_df.withColumn("rn", row_number().over(dedup_window))
        .filter(col("rn") == 1)
        .drop("rn")
    )

    silver_df.write.mode("overwrite").partitionBy("event_date").parquet(silver_path)


if __name__ == "__main__":
    main()