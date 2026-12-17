import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "payments.transactions.raw")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "payments.transactions.dlq")

USERS = ["USR-1001", "USR-1002", "USR-1003", "USR-1004", "USR-1005", "USR-1006"]
MERCHANTS = [
    ("M-ELECTRONICS", "electronics", "US"),
    ("M-GROCERY", "grocery", "MA"),
    ("M-TRAVEL", "travel", "FR"),
    ("M-GAMING", "digital_goods", "NG"),
    ("M-PHARMACY", "healthcare", "MA"),
]
CHANNELS = ["CARD_ONLINE", "CARD_POS", "WALLET"]


def create_producer(retries: int = 15) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP.split(","),
                value_serializer=lambda v: v.encode("utf-8") if isinstance(v, str) else json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
            )
        except Exception as exc:
            print(f"Kafka not ready (attempt {attempt}/{retries}): {exc}")
            time.sleep(3)
    raise RuntimeError("Could not connect to Kafka")


def build_transaction(late: bool = False, suspicious: bool = False) -> dict:
    now = datetime.now(timezone.utc)
    tx_time = now - timedelta(minutes=random.randint(10, 40)) if late else now
    user_id = random.choice(USERS)
    merchant_id, category, country = random.choice(MERCHANTS)

    if suspicious:
        amount = round(random.uniform(650.0, 3200.0), 2)
        foreign_txn = 1
        ip_risk_score = round(random.uniform(0.72, 0.99), 3)
        velocity_10m = random.randint(5, 14)
    else:
        amount = round(random.uniform(4.0, 240.0), 2)
        foreign_txn = 1 if country != "MA" and random.random() < 0.25 else 0
        ip_risk_score = round(random.uniform(0.01, 0.45), 3)
        velocity_10m = random.randint(1, 4)

    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id,
        "merchant_id": merchant_id,
        "merchant_category": category,
        "country": country,
        "channel": random.choice(CHANNELS),
        "event_timestamp": tx_time.isoformat(),
        "amount": amount,
        "currency": "MAD" if country == "MA" else "USD",
        "foreign_txn": foreign_txn,
        "ip_risk_score": ip_risk_score,
        "velocity_10m": velocity_10m,
    }


def main() -> None:
    producer = create_producer()
    print(f"Streaming transactions to '{RAW_TOPIC}' and bad records to '{DLQ_TOPIC}'...")

    while True:
        roll = random.random()
        if roll < 0.08:
            producer.send(DLQ_TOPIC, key="corrupt_tx", value="{bad_json_tx")
            print("Sent malformed transaction to DLQ")
        else:
            is_late = 0.08 <= roll < 0.20
            is_suspicious = random.random() < 0.22
            tx = build_transaction(late=is_late, suspicious=is_suspicious)
            producer.send(RAW_TOPIC, key=tx["user_id"], value=tx)
            tag = f"{'LATE' if is_late else 'ON-TIME'}/{'HIGH-RISK' if is_suspicious else 'NORMAL'}"
            print(f"Sent [{tag}] {tx['user_id']} -> {tx['merchant_id']} (${tx['amount']})")

        producer.flush()
        time.sleep(1.5)


if __name__ == "__main__":
    main()