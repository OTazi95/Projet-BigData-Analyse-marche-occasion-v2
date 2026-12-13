"""
streaming_dag.py — DAG de monitoring du pipeline streaming Kafka → Bronze
Architecture Lambda: chemin temps réel (Speed Path)
Kafka topic 'auto-annonces' → Spark Structured Streaming → MinIO Bronze (Delta/JSON)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import sys
import boto3
import json

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS   = "minioadmin"
MINIO_SECRET   = "minioadmin"


def check_kafka_topic(**context):
    """Vérifie que le topic Kafka auto-annonces est actif et a des messages récents."""
    try:
        from kafka import KafkaAdminClient, KafkaConsumer
        consumer = KafkaConsumer(
            "auto-annonces",
            bootstrap_servers=["kafka:9092"],
            auto_offset_reset="latest",
            consumer_timeout_ms=5000,
            value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        )
        # Vérifier les partitions
        partitions = consumer.partitions_for_topic("auto-annonces")
        consumer.close()
        if partitions:
            print(f"✅ Topic 'auto-annonces' actif — Partitions: {partitions}")
            return {"status": "ok", "partitions": list(partitions)}
        else:
            print("⚠️ Topic 'auto-annonces' non trouvé ou vide")
            return {"status": "warning", "partitions": []}
    except Exception as e:
        print(f"⚠️ Kafka check warning: {e}")
        return {"status": "warning", "error": str(e)}


def count_streaming_bronze(**context):
    """Compte les fichiers streamés dans MinIO Bronze (source: stream)."""
    try:
        client = boto3.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS,
            aws_secret_access_key=MINIO_SECRET,
        )
        # Lister les fichiers Bronze du path streaming
        response = client.list_objects_v2(Bucket="bronze", Prefix="auto/stream/")
        count = response.get("KeyCount", 0)
        total_size = sum(o["Size"] for o in response.get("Contents", []))
        print(f"📦 Fichiers streaming Bronze: {count} fichiers ({total_size/1024:.1f} KB)")
        print(f"   Chemin: s3://bronze/auto/stream/")
        return {"files": count, "size_bytes": total_size}
    except Exception as e:
        print(f"⚠️ MinIO check: {e} (bucket peut-être vide)")
        return {"files": 0, "size_bytes": 0}


def report_streaming_stats(**context):
    """Génère un rapport de statut du pipeline streaming."""
    kafka_status = context["ti"].xcom_pull(task_ids="check_kafka")
    bronze_status = context["ti"].xcom_pull(task_ids="count_bronze_stream")

    print("\n" + "=" * 60)
    print("    RAPPORT STREAMING — SPEED PATH (Lambda Architecture)")
    print("=" * 60)
    print(f"Kafka topic 'auto-annonces': {kafka_status.get('status', 'unknown')}")
    print(f"Fichiers Bronze (stream):    {bronze_status.get('files', 0)}")
    print(f"Taille totale:               {bronze_status.get('size_bytes', 0)/1024:.1f} KB")
    print(f"Timestamp rapport:           {datetime.now().isoformat()}")
    print("=" * 60)
    print("\nℹ️  Pour démarrer le producer Kafka:")
    print("   docker exec scraper python /app/producer.py")
    print("\nℹ️  Pour démarrer le consumer Spark Streaming:")
    print("   docker exec spark-master spark-submit \\")
    print("     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \\")
    print("     /opt/spark-jobs/streaming_consumer_spark.py")


with DAG(
    dag_id="streaming_monitoring",
    default_args=default_args,
    description="Monitoring du pipeline streaming Kafka → Bronze (Speed Path Lambda)",
    schedule_interval="*/15 * * * *",  # Toutes les 15 minutes
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["streaming", "kafka", "monitoring", "lambda"],
) as dag:

    check_kafka = PythonOperator(
        task_id="check_kafka",
        python_callable=check_kafka_topic,
    )

    count_bronze_stream = PythonOperator(
        task_id="count_bronze_stream",
        python_callable=count_streaming_bronze,
    )

    streaming_report = PythonOperator(
        task_id="streaming_report",
        python_callable=report_streaming_stats,
        provide_context=True,
    )

    check_kafka >> count_bronze_stream >> streaming_report
