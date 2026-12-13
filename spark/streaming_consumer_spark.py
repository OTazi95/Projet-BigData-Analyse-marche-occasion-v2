"""
streaming_consumer_spark.py — Spark Structured Streaming (Speed Path Lambda)
------------------------------------------------------------------------------
Implémente le Speed Path complet de l'Architecture Lambda avec Spark 4.0 :
  1. Lit en flux continu le topic Kafka 'auto-annonces' (annonces réelles)
  2. Archive chaque micro-batch sans perte en Bronze (Delta Lake + JSON MinIO)
  3. Réconcilie immédiatement en temps réel dans la couche de service Gold
     (PostgreSQL gold_annonces via ON CONFLICT (url) DO UPDATE)

Démonstration Lambda exigée par le Cahier des Charges :
  - Batch Path (avito.ma + wandaloo.com) ─┐
                                          ├──► Réconciliation dans Gold (url unique)
  - Speed Path (kafka_stream_avito)      ─┘
"""

import os
import json
from datetime import datetime
import boto3
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp, lit
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType
)
from minio_delta_sync import sync_dir_to_minio

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_NAME = "auto-annonces"
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")

POSTGRES_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "database": os.getenv("POSTGRES_DB", "auto_warehouse"),
    "user": os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "admin"),
}

LOCAL_BRONZE_DELTA = "/tmp/lakehouse/bronze/stream_delta"
CHECKPOINT_PATH = "/tmp/lakehouse/checkpoints/stream"

ANNONCE_SCHEMA = StructType([
    StructField("source",       StringType(),  True),
    StructField("titre",        StringType(),  True),
    StructField("marque",       StringType(),  True),
    StructField("modele",       StringType(),  True),
    StructField("annee",        IntegerType(), True),
    StructField("prix",         LongType(),    True),
    StructField("kilometrage",  LongType(),    True),
    StructField("carburant",    StringType(),  True),
    StructField("boite",        StringType(),  True),
    StructField("url",          StringType(),  True),
    StructField("localisation", StringType(),  True),
    StructField("event_type",   StringType(),  True),
    StructField("scraped_at",   StringType(),  True),
])


def create_spark_session() -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("StreamingConsumer_SpeedPath_Lambda")
        .config("spark.jars.ivy", "/tmp/.ivy2")
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.13:4.0.0,"
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0,"
            "org.postgresql:postgresql:42.7.3"
        )
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def process_micro_batch(batch_df, batch_id: int):
    count = batch_df.count()
    if count == 0:
        return

    print(f"⚡ [Speed Path Batch #{batch_id}] {count} événements Kafka reçus")

    # 1. Écriture Bronze Delta Lake + synchro MinIO
    batch_df.write.format("delta").mode("append").save(LOCAL_BRONZE_DELTA)
    sync_dir_to_minio(LOCAL_BRONZE_DELTA, "bronze", "stream_delta", clean_remote=False)

    # 2. Archivage JSON brut dans s3://bronze/auto/stream/ pour prise en compte par le Batch Path
    rows_dict = [r.asDict() for r in batch_df.collect()]
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    s3.put_object(
        Bucket="bronze",
        Key=f"auto/stream/stream_batch_{batch_id:05d}_{ts}.json",
        Body=json.dumps(rows_dict, default=str, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )

    # 3. Réconciliation temps réel dans la Serving Layer Gold (PostgreSQL)
    conn = psycopg2.connect(**POSTGRES_CONFIG)
    cur = conn.cursor()
    dedup_by_url = {}
    for r in rows_dict:
        url = r.get("url")
        if not url or not r.get("titre"):
            continue
        dedup_by_url[url] = (
            r.get("titre"),
            r.get("marque") or "Autre",
            r.get("modele"),
            int(r["prix"]) if r.get("prix") else None,
            int(r["kilometrage"]) if r.get("kilometrage") is not None else None,
            int(r["annee"]) if r.get("annee") else None,
            r.get("carburant") or "Inconnu",
            r.get("boite") or "Inconnu",
            r.get("source") or "kafka_stream_avito",
            url,
            r.get("localisation") or "Inconnu",
            "fr",
            datetime.now(),
        )

    if dedup_by_url:
        execute_values(
            cur,
            """
            INSERT INTO gold_annonces (
                titre, marque, modele, prix, kilometrage, annee, carburant, boite_vitesse,
                source, url, localisation, langue, processed_at
            ) VALUES %s
            ON CONFLICT (url) DO UPDATE SET
                prix         = EXCLUDED.prix,
                kilometrage  = EXCLUDED.kilometrage,
                source       = EXCLUDED.source,
                processed_at = EXCLUDED.processed_at;
            """,
            list(dedup_by_url.values()),
        )
        cur.execute("""
            DELETE FROM gold_annonces_par_source;
            INSERT INTO gold_annonces_par_source (source, nb_annonces, updated_at)
            SELECT source, COUNT(*), NOW() FROM gold_annonces GROUP BY source;
        """)
        conn.commit()
    cur.close()
    conn.close()
    print(f"✅ [Speed Path Batch #{batch_id}] {len(dedup_by_url)} annonces réconciliées en temps réel dans Gold !")


def run_streaming():
    spark = create_spark_session()
    os.makedirs(CHECKPOINT_PATH, exist_ok=True)

    print("\n" + "=" * 65)
    print("⚡ SPEED PATH LAMBDA — Spark 4.0 Structured Streaming")
    print(f"   Kafka: {KAFKA_BOOTSTRAP} | Topic: {TOPIC_NAME}")
    print("   Destinations: Bronze MinIO (Delta + JSON) & Gold PostgreSQL")
    print("=" * 65 + "\n")

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_NAME)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), ANNONCE_SCHEMA).alias("data"),
        col("timestamp").alias("kafka_timestamp"),
        col("offset").alias("kafka_offset"),
        col("partition").alias("kafka_partition"),
    ).select(
        col("data.*"),
        col("kafka_timestamp"),
        col("kafka_offset"),
        col("kafka_partition"),
        current_timestamp().alias("ingested_at"),
        lit("kafka_stream").alias("ingestion_mode"),
    )

    query = (
        parsed_df.writeStream
        .foreachBatch(process_micro_batch)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="15 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    run_streaming()
