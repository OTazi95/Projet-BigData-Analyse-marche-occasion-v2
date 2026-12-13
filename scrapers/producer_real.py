"""
producer_real.py — Kafka Producer avec les VRAIES annonces de avito_cars.csv
----------------------------------------------------------------------------
Diffuse en temps réel les vraies annonces automobiles marocaines vers le topic
Kafka 'auto-annonces' (Speed Path de l'architecture Lambda). Aucune donnée simulée.
"""

import os
import sys
import json
import time
import random
from datetime import datetime
import pandas as pd
from kaggle_loader import find_dataset_file, normalize_real_avito_row

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_NAME = "auto-annonces"


def load_real_records(limit: int = 5000) -> list:
    csv_path = find_dataset_file()
    if not csv_path:
        print("❌ Dataset réel avito_cars.csv introuvable !")
        sys.exit(1)

    print(f"📂 Chargement des vraies annonces depuis {csv_path}...")
    df = pd.read_csv(csv_path, encoding="utf-8", on_bad_lines="skip").tail(limit)
    records = []
    for idx, row in df.iterrows():
        if pd.isna(row.get("titre")):
            continue
        rec = normalize_real_avito_row(row, idx)
        rec["source"] = "kafka_stream_avito"
        rec["event_type"] = "real_listing_stream"
        records.append(rec)
    random.shuffle(records)
    return records


def run_producer():
    from kafka import KafkaProducer

    records = load_real_records()
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    print(f"🚀 Kafka Producer RÉEL démarré sur {KAFKA_BOOTSTRAP} → topic '{TOPIC_NAME}' ({len(records)} annonces)")
    sent = 0
    while True:
        for rec in records:
            rec["scraped_at"] = datetime.now().isoformat()
            producer.send(TOPIC_NAME, rec)
            sent += 1
            if sent % 10 == 1:
                print(f"📤 [{sent}] {rec['titre']} | {rec['prix']} DH | {rec['localisation']}")
            time.sleep(1.5)
        producer.flush()


if __name__ == "__main__":
    run_producer()
