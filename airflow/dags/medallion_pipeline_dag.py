from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import sys

sys.path.insert(0, '/opt/airflow/dags/scripts')
from great_expectations_checks import run_quality_checks

SPARK_JOB_URL = "http://spark-master:8999/run"

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def _trigger_spark_job(script_path: str):
    """Déclenche un job PySpark + Delta Lake sur le conteneur spark-master."""
    resp = requests.post(
        SPARK_JOB_URL,
        json={"script": script_path, "master": "local[*]"},
        timeout=1800,
    )
    data = resp.json()
    print("=== SPARK STDOUT ===\n", data.get("stdout", ""))
    if resp.status_code != 200 or data.get("returncode", 1) != 0:
        print("=== SPARK STDERR ===\n", data.get("stderr", ""))
        raise RuntimeError(f"Échec du job Spark {script_path} (code={data.get('returncode')})")


def silver_pipeline():
    """Exécute la transformation Spark Bronze -> Silver (Delta Lake)."""
    _trigger_spark_job("/opt/spark-jobs/bronze_to_silver.py")


def gold_pipeline():
    """Exécute la transformation Spark Silver -> Gold (Delta Lake + Cube Spark SQL + PostgreSQL)."""
    _trigger_spark_job("/opt/spark-jobs/silver_to_gold.py")


with DAG(
    dag_id="medallion_pipeline",
    default_args=default_args,
    description="Pipeline Spark & Delta Lake : Bronze → Silver → Qualité → Gold (Cube SQL)",
    schedule_interval="30 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["medallion", "etl", "spark", "delta"],
) as dag:

    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=silver_pipeline,
    )

    quality_checks = PythonOperator(
        task_id="quality_checks",
        python_callable=run_quality_checks,
    )

    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=gold_pipeline,
    )

    bronze_to_silver >> silver_to_gold >> quality_checks
