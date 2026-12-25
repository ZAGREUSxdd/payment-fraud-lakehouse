# 🛡️ Payment Fraud Detection Lakehouse

![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)

> A real-time and batch **Medallion Lakehouse** (`Bronze → Silver → Gold`) that ingests simulated payment transactions, flags high-risk activity using rule-based scoring, enforces **Soda Core** data quality gates, and computes daily fraud summaries.

---

## 🏗️ Architecture

```text
[Transaction Generator] ──▶ [Apache Kafka: payments.transactions.raw]
                                      │
                         ┌────────────┴────────────┐
                         ▼                         ▼
             [Spark Stream → Bronze]     [Dead-Letter Topic]
             (Raw JSON + event_date)     (Malformed JSON/schema)
                         │
                         ▼
            [Spark Batch → Silver]
            (Deduplicated by transaction_id,
             validated ranges, risk_tier scoring)
                         │
                         ▼
           [Soda Core Quality Gate]
           (Null, duplicate & range checks)
                         │
                         ▼
             [Spark Batch → Gold]
             (Daily user/country volume,
              high-risk counts & avg IP risk)
                         │
                         ▼
            [Apache Airflow DAG]
            (Scheduled runs + idempotent
             backfills via logical date)
```

---

## ✨ Key Engineering Features

| Feature | Description |
| :--- | :--- |
| **Realistic Fraud Stream** | Generates normal, high-risk, late-arriving, and corrupt payment events across users, merchants, and channels (`CARD_ONLINE`, `CARD_POS`, `WALLET`), isolating bad payloads in `payments.transactions.dlq`. |
| **Rule-Based Risk Scoring** | Parses raw Kafka JSON into strict schemas, deduplicates by `transaction_id`, and assigns `risk_tier` (`HIGH_RISK`, `MEDIUM_RISK`, `LOW_RISK`) from amount, IP risk score, 10-minute velocity, and foreign-transaction flags. |
| **Data Quality Gate** | Soda Core validates Silver (`row_count > 0`, zero missing/duplicate IDs, valid amount & IP risk bounds) before Gold metrics are computed. |
| **Idempotent Backfills** | Airflow passes `{{ ds }}` to every batch stage so re-running any historical date overwrites only that `event_date` partition without duplicating rows. |

---

## 🛠️ Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Streaming** | Apache Kafka & Zookeeper |
| **Processing** | Apache Spark 3.5.3 (PySpark via `spark-submit`) |
| **Storage** | RustFS (S3-compatible object storage, Parquet) |
| **Data Quality** | Soda Core (`soda-core-spark-df`) |
| **Orchestration** | Apache Airflow 2.10.4 |
| **Infrastructure** | Docker Compose |

---

## 📂 Project Structure

```text
payment-fraud-lakehouse/
├── docker-compose.yml
├── .env.example
├── .gitignore
├── generator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── produce_transactions.py
├── spark_jobs/
│   ├── bronze_ingest.py
│   ├── silver_transform.py
│   ├── run_soda_check.py
│   └── gold_fraud_metrics.py
├── soda/
│   ├── configuration.yml
│   └── checks.yml
└── dags/
    └── fraud_lakehouse_dag.py
```

---

## 🚀 Quick Start

### Prerequisites
- **Docker Desktop** (recommended: **12–16 GB RAM** allocated)
- **Git**

### 1. Clone & Configure
```powershell
git clone https://github.com/ZAGREUSxdd/payment-fraud-lakehouse.git
cd payment-fraud-lakehouse
cp .env.example .env
```

### 2. Start the Platform
```powershell
docker compose up -d --build
```

| Service | URL | Credentials |
| :--- | :--- | :--- |
| **Object Storage (RustFS)** | `http://localhost:9001` | `minioadmin` / `minioadmin123` |
| **Airflow UI** | `http://localhost:8080` | `admin` / `admin` |

### 3. Verify Live Transactions
```powershell
docker compose logs --tail=15 generator
```

### 4. Run the Pipeline Manually (PowerShell)
```powershell
$TODAY = (Get-Date).ToUniversalTime().ToString("yyyy-MM-dd")

# 1. Bronze: Kafka → Object Storage
docker compose exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4 `
  /opt/spark/work-dir/spark_jobs/bronze_ingest.py --batch-seconds 15

# 2. Silver: Validate, Score & Deduplicate
docker compose exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.hadoop:hadoop-aws:3.3.4 `
  /opt/spark/work-dir/spark_jobs/silver_transform.py --target-date $TODAY

# 3. Quality Gate: Soda Core Checks
docker compose exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.hadoop:hadoop-aws:3.3.4 `
  /opt/spark/work-dir/spark_jobs/run_soda_check.py --target-date $TODAY

# 4. Gold: Daily Fraud Summaries
docker compose exec spark /opt/spark/bin/spark-submit `
  --packages org.apache.hadoop:hadoop-aws:3.3.4 `
  /opt/spark/work-dir/spark_jobs/gold_fraud_metrics.py --target-date $TODAY
```

### 5. Clean Up
```powershell
docker compose down -v
```
