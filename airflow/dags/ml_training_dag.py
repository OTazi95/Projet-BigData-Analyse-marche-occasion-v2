"""
ml_training_dag.py — DAG Airflow pour l'entraînement MLlib + suivi MLflow
---------------------------------------------------------------------------
Orchestre le pipeline ML complet sur le conteneur Spark existant :
  1. Vérification que Silver est alimenté
  2. Entraînement RandomForest sur Silver Delta Lake (Spark MLlib)
  3. Évaluation et logging des métriques dans MLflow
  4. Sauvegarde des prédictions dans gold_ml_predictions (PostgreSQL)
  5. Rapport de qualité du modèle
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests

SPARK_JOB_URL = "http://spark-master:8999/run"

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": False,
}


def check_silver_data(**context):
    """Vérifie que la couche Silver contient assez de données pour l'entraînement."""
    import boto3

    client = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
    )
    response = client.list_objects_v2(Bucket="silver", Prefix="auto/")
    count = response.get("KeyCount", 0)
    total_size = sum(o["Size"] for o in response.get("Contents", []))
    print(f"📊 Silver: {count} fichiers, {total_size/1024/1024:.2f} MB")
    if count == 0:
        raise ValueError("❌ Silver layer est vide — exécuter d'abord medallion_pipeline")
    return {"files": count, "size_bytes": total_size}


def trigger_spark_ml(**context):
    """Déclenche ml_price_prediction.py sur le conteneur spark-master."""
    resp = requests.post(
        SPARK_JOB_URL,
        json={"script": "/opt/spark-jobs/ml_price_prediction.py", "master": "local[*]"},
        timeout=1800,
    )
    data = resp.json()
    print("=== SPARK ML STDOUT ===\n", data.get("stdout", ""))
    if resp.status_code != 200 or data.get("returncode", 1) != 0:
        print("=== SPARK ML STDERR ===\n", data.get("stderr", ""))
        raise RuntimeError(f"Échec entraînement Spark ML (code={data.get('returncode')})")


def report_ml_results(**context):
    """Affiche un résumé des derniers résultats ML depuis PostgreSQL."""
    import psycopg2
    import pandas as pd

    conn = psycopg2.connect(
        host="postgres", port=5432,
        database="auto_warehouse",
        user="admin", password="admin"
    )
    df = pd.read_sql("""
        SELECT
            COUNT(*) as nb_predictions,
            ROUND(AVG(erreur_pct)::numeric, 2) as erreur_moy_pct,
            ROUND(MIN(erreur_pct)::numeric, 2) as erreur_min_pct,
            ROUND(MAX(erreur_pct)::numeric, 2) as erreur_max_pct,
            ROUND(AVG(prix_reel)::numeric, 0) as prix_reel_moyen,
            ROUND(AVG(prix_predit)::numeric, 0) as prix_predit_moyen,
            MAX(created_at) as derniere_execution
        FROM gold_ml_predictions
    """, conn)
    conn.close()

    print("\n" + "=" * 60)
    print("📈 RAPPORT ML — Prédiction Prix Automobile")
    print("=" * 60)
    print(df.to_string(index=False))
    print("=" * 60)


with DAG(
    dag_id="ml_price_prediction",
    default_args=default_args,
    description="Pipeline ML Spark MLlib + MLflow — Prédiction Prix Automobile Marocain",
    schedule_interval="0 2 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["ml", "mlflow", "spark", "automobile"],
) as dag:

    check_silver = PythonOperator(
        task_id="check_silver_data",
        python_callable=check_silver_data,
    )

    train_model = PythonOperator(
        task_id="spark_ml_training",
        python_callable=trigger_spark_ml,
    )

    report = PythonOperator(
        task_id="report_ml_results",
        python_callable=report_ml_results,
    )

    check_silver >> train_model >> report
