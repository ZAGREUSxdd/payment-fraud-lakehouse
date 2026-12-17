import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, max as spark_max, round as spark_round, sum as spark_sum, when


def build_spark() -> SparkSession:
    endpoint = os.getenv("S3_ENDPOINT", "http://rustfs:9000")
    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    return (
        SparkSession.builder.appName("FraudGoldMetrics")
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
    silver_path = f"s3a://{bucket}/silver/transactions"
    gold_path = f"s3a://{bucket}/gold/daily_user_fraud_summary"

    silver_day_df = spark.read.parquet(silver_path).filter(col("event_date") == args.target_date)

    gold_df = (
        silver_day_df.groupBy("event_date", "user_id", "country")
        .agg(
            count("*").alias("total_txns"),
            spark_sum(when(col("risk_tier") == "HIGH_RISK", 1).otherwise(0)).alias("high_risk_txns"),
            spark_sum(when(col("risk_tier") == "HIGH_RISK", col("amount")).otherwise(0.0)).alias("high_risk_volume"),
            spark_round(spark_sum("amount"), 2).alias("total_volume"),
            spark_round(avg("ip_risk_score"), 3).alias("avg_ip_risk"),
            spark_max("velocity_10m").alias("max_velocity_10m"),
        )
    )

    gold_df.write.mode("overwrite").partitionBy("event_date").parquet(gold_path)


if __name__ == "__main__":
    main()