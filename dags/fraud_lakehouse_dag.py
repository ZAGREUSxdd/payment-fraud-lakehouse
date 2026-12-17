from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(seconds=20),
}

with DAG(
    dag_id="payment_fraud_lakehouse_etl",
    default_args=DEFAULT_ARGS,
    description="Bronze -> Silver -> Soda Quality Gate -> Gold payment fraud pipeline",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["portfolio", "fraud", "kafka", "spark", "soda"],
) as dag:
    target_date = "{{ ds }}"

    bronze_ingest = BashOperator(
        task_id="bronze_kafka_to_storage",
        bash_command="/opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4 /opt/spark/work-dir/spark_jobs/bronze_ingest.py --batch-seconds 15",
    )

    silver_transform = BashOperator(
        task_id="silver_score_and_dedup",
        bash_command=f"/opt/spark/bin/spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4 /opt/spark/work-dir/spark_jobs/silver_transform.py --target-date {target_date}",
    )

    soda_quality_gate = BashOperator(
        task_id="soda_silver_quality_gate",
        bash_command=f"/opt/spark/bin/spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4 /opt/spark/work-dir/spark_jobs/run_soda_check.py --target-date {target_date}",
    )

    gold_metrics = BashOperator(
        task_id="gold_daily_fraud_summary",
        bash_command=f"/opt/spark/bin/spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4 /opt/spark/work-dir/spark_jobs/gold_fraud_metrics.py --target-date {target_date}",
    )

    bronze_ingest >> silver_transform >> soda_quality_gate >> gold_metrics