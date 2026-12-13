"""
Machine Learning Pipeline: Used Car Price Prediction
-----------------------------------------------------
Trains a Spark MLlib RandomForestRegressor on Silver Delta Lake data (s3a://silver/auto/),
performs feature engineering (StringIndexer, age, log(mileage), VectorAssembler),
evaluates performance (RMSE, MAE, R²), logs parameters, metrics, and model to MLflow,
and stores model predictions in PostgreSQL gold_ml_predictions table.
"""

import os
import sys
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, log, abs, round as spark_round,
    current_timestamp, year, current_date
)
from pyspark.sql.types import DoubleType, IntegerType, LongType
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator

# Optional Delta pip configuration helper
try:
    from delta import configure_spark_with_delta_pip
except ImportError:
    configure_spark_with_delta_pip = lambda b: b

# Configuration constants
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "auto_warehouse")
POSTGRES_USER = os.getenv("POSTGRES_USER", "admin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "admin")
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")

SILVER_PATH = "s3a://silver/auto/"
LOCAL_SILVER_DIR = "/tmp/lakehouse/silver/auto"
JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"


def create_spark_session(app_name="ML_PricePrediction_Auto") -> SparkSession:
    """Creates and configures a SparkSession with Delta Lake 4.0 support."""
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.ivy", "/tmp/.ivy2")
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.13:4.0.0,org.postgresql:postgresql:42.7.3"
        )
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def log_lineage(pipeline: str, source: str, destination: str, nb_records: int, status: str, message: str = ""):
    """Logs pipeline execution metadata to PostgreSQL data_lineage table."""
    try:
        import psycopg2
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            database=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
        )
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS data_lineage (
                id          SERIAL PRIMARY KEY,
                pipeline    VARCHAR(100),
                source      VARCHAR(200),
                destination VARCHAR(200),
                nb_records  INTEGER,
                status      VARCHAR(50),
                message     TEXT,
                executed_at TIMESTAMP DEFAULT NOW()
            );
        """)
        cur.execute(
            """
            INSERT INTO data_lineage (pipeline, source, destination, nb_records, status, message)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (pipeline, source, destination, int(nb_records), status, message),
        )
        conn.commit()
        cur.close()
        conn.close()
        print(f"📝 Lineage logged successfully: [{pipeline}] {source} -> {destination} ({nb_records} records, status={status})")
    except Exception as e:
        print(f"⚠️ Warning: Unable to log lineage to PostgreSQL: {e}")


def ensure_postgres_predictions_table():
    """Creates the gold_ml_predictions table in PostgreSQL if not present."""
    try:
        import psycopg2
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            database=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
        )
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS gold_ml_predictions (
                id           SERIAL PRIMARY KEY,
                titre        TEXT,
                marque       VARCHAR(100),
                annee        INTEGER,
                km_clean     BIGINT,
                carburant    VARCHAR(50),
                localisation VARCHAR(100),
                prix_reel    BIGINT,
                prix_predit  DOUBLE PRECISION,
                difference   DOUBLE PRECISION,
                erreur_pct   DOUBLE PRECISION,
                created_at   TIMESTAMP
            );
        """)
        conn.commit()
        cur.close()
        conn.close()
        print("✅ PostgreSQL table 'gold_ml_predictions' ready.")
    except Exception as e:
        print(f"⚠️ Warning: Could not verify PostgreSQL table gold_ml_predictions: {e}")


def run_ml_price_prediction(spark: SparkSession = None):
    """
    Executes full MLlib workflow:
    - Loads Silver Delta Lake dataset
    - Filters valid labels and numerical features
    - Computes car age and log(mileage)
    - Builds Spark ML Pipeline (StringIndexers -> VectorAssembler -> RandomForestRegressor)
    - Splits 80/20 train/test
    - Evaluates RMSE, MAE, R²
    - Tracks experiment in MLflow
    - Saves predictions to PostgreSQL gold_ml_predictions table
    """
    should_stop_spark = False
    if spark is None:
        spark = create_spark_session()
        should_stop_spark = True

    print("\n" + "=" * 70)
    print("🚀 STARTING SPARK MLLIB PRICE PREDICTION PIPELINE")
    print(f"📥 Silver Data Source: {SILVER_PATH}")
    print(f"📡 MLflow Tracking URI: {MLFLOW_TRACKING_URI}")
    print("=" * 70)

    try:
        # 1. Read Silver from Delta Lake
        from minio_delta_sync import download_prefix_from_minio
        if not os.path.exists(os.path.join(LOCAL_SILVER_DIR, "_delta_log")):
            download_prefix_from_minio("silver", "auto/", LOCAL_SILVER_DIR)
        print(f"📖 Loading Silver Delta dataset from: {SILVER_PATH}")
        silver_df = spark.read.format("delta").load(LOCAL_SILVER_DIR)
        initial_count = silver_df.count()
        print(f"📥 Silver records loaded: {initial_count}")

        if initial_count == 0:
            print("⚠️ Silver dataset is empty. Cannot train model.")
            log_lineage("ml_price_prediction", SILVER_PATH, "gold_ml_predictions", 0, "FAILED", "Empty silver dataset")
            return

        # 2. Data Cleaning & Validation for ML
        # Drop rows where prix_clean is null or km_clean is null or annee is null
        valid_df = silver_df.filter(
            col("prix_clean").isNotNull() & (col("prix_clean") > 1000) & (col("prix_clean") < 5000000) &
            col("km_clean").isNotNull() & (col("km_clean") >= 0) &
            col("annee").isNotNull() & (col("annee") >= 1990) & (col("annee") <= 2026)
        )

        valid_count = valid_df.count()
        print(f"🧹 Cleaned dataset for ML: {valid_count} valid records (dropped {initial_count - valid_count} outliers/nulls).")

        if valid_count < 20:
            print(f"⚠️ Insufficient records ({valid_count}) for ML training (minimum 20 required).")
            return

        # Handle null values in categorical columns
        clean_df = valid_df.na.fill({
            "marque": "Autre",
            "carburant": "Inconnu",
            "boite": "Inconnu",
            "localisation": "Inconnu",
            "titre": "Sans titre"
        })

        # 3. Feature Engineering:
        # - age = current_year - annee
        # - km_log = log(km_clean + 1)
        current_year = datetime.now().year
        featured_df = clean_df.withColumn(
            "age",
            when((lit(current_year) - col("annee")) < 0, lit(0.0)).otherwise((lit(current_year) - col("annee")).cast(DoubleType()))
        ).withColumn(
            "km_log",
            log(col("km_clean").cast(DoubleType()) + lit(1.0))
        ).withColumn(
            "km_clean_dbl",
            col("km_clean").cast(DoubleType())
        ).withColumn(
            "annee_dbl",
            col("annee").cast(DoubleType())
        )

        # 4. MLlib Pipeline Definition
        # Categorical Indexers with handleInvalid='keep' for robustness
        indexer_marque = StringIndexer(inputCol="marque", outputCol="marque_idx", handleInvalid="keep")
        indexer_carburant = StringIndexer(inputCol="carburant", outputCol="carburant_idx", handleInvalid="keep")
        indexer_boite = StringIndexer(inputCol="boite", outputCol="boite_idx", handleInvalid="keep")
        indexer_localisation = StringIndexer(inputCol="localisation", outputCol="localisation_idx", handleInvalid="keep")

        feature_cols = [
            "marque_idx", "carburant_idx", "boite_idx", "localisation_idx",
            "annee_dbl", "age", "km_clean_dbl", "km_log"
        ]

        assembler = VectorAssembler(
            inputCols=feature_cols,
            outputCol="features",
            handleInvalid="skip"
        )

        rf = RandomForestRegressor(
            featuresCol="features",
            labelCol="prix_clean",
            predictionCol="prediction",
            numTrees=100,
            maxDepth=8,
            maxBins=256,
            seed=42
        )

        pipeline = Pipeline(stages=[
            indexer_marque,
            indexer_carburant,
            indexer_boite,
            indexer_localisation,
            assembler,
            rf
        ])

        # 5. Train / Test Split (80 / 20)
        print("✂️ Splitting dataset: 80% Train, 20% Test (seed=42)...")
        train_df, test_df = featured_df.randomSplit([0.8, 0.2], seed=42)
        train_count = train_df.count()
        test_count = test_df.count()
        print(f"📊 Training records: {train_count} | Test records: {test_count}")

        # 6. Fit Pipeline
        print("🌲 Fitting RandomForestRegressor pipeline...")
        pipeline_model = pipeline.fit(train_df)
        print("✅ Model training complete.")

        # 7. Make Predictions on Test Set
        predictions = pipeline_model.transform(test_df)

        # 8. Evaluation Metrics
        evaluator_rmse = RegressionEvaluator(labelCol="prix_clean", predictionCol="prediction", metricName="rmse")
        evaluator_mae = RegressionEvaluator(labelCol="prix_clean", predictionCol="prediction", metricName="mae")
        evaluator_r2 = RegressionEvaluator(labelCol="prix_clean", predictionCol="prediction", metricName="r2")

        rmse = float(evaluator_rmse.evaluate(predictions))
        mae = float(evaluator_mae.evaluate(predictions))
        r2 = float(evaluator_r2.evaluate(predictions))

        print("\n" + "-" * 50)
        print("📈 MODEL EVALUATION RESULTS")
        print("-" * 50)
        print(f"RMSE (Root Mean Squared Error): {rmse:,.2f} MAD")
        print(f"MAE  (Mean Absolute Error):    {mae:,.2f} MAD")
        print(f"R²   (Coefficient of Determ.): {r2:.4f}")
        print("-" * 50)

        # 9. Extract and Display Top 5 Feature Importances
        rf_stage = pipeline_model.stages[-1]
        importances = rf_stage.featureImportances.toArray()
        feature_importance_list = sorted(
            zip(feature_cols, importances),
            key=lambda x: x[1],
            reverse=True
        )

        print("\n🌟 Top 5 Feature Importances:")
        for idx, (feat_name, imp) in enumerate(feature_importance_list[:5], 1):
            bar = "█" * int(imp * 40)
            print(f"  {idx}. {feat_name:<20} : {imp:.4f} {bar}")

        # 10. MLflow Tracking
        print(f"\n📡 Tracking run with MLflow at {MLFLOW_TRACKING_URI}...")
        try:
            import mlflow
            import mlflow.spark

            mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
            mlflow.set_experiment("automobile-price-prediction")

            with mlflow.start_run(run_name="RandomForest_v1"):
                mlflow.log_params({
                    "model_type": "RandomForestRegressor",
                    "numTrees": 100,
                    "maxDepth": 8,
                    "seed": 42,
                    "train_split": 0.8,
                    "train_records": train_count,
                    "test_records": test_count,
                    "features": ",".join(feature_cols)
                })
                mlflow.log_metrics({
                    "rmse": rmse,
                    "mae": mae,
                    "r2": r2
                })
                for feat, imp in feature_importance_list:
                    mlflow.log_metric(f"importance_{feat}", float(imp))

                mlflow.spark.log_model(pipeline_model, "rf_model")
                print("✅ MLflow: parameters, metrics, and model logged successfully.")
        except Exception as mlf_err:
            print(f"⚠️ MLflow logging skipped/failed: {mlf_err}")

        # 11. Save Predictions to PostgreSQL
        ensure_postgres_predictions_table()
        print(f"💾 Saving predictions to PostgreSQL 'gold_ml_predictions' via JDBC...")

        pred_to_save = predictions.select(
            col("titre"),
            col("marque"),
            col("annee").cast(IntegerType()),
            col("km_clean").cast(LongType()),
            col("carburant"),
            col("localisation"),
            col("prix_clean").cast(LongType()).alias("prix_reel"),
            spark_round(col("prediction"), 2).alias("prix_predit"),
            spark_round(abs(col("prix_clean") - col("prediction")), 2).alias("difference"),
            spark_round(abs(col("prix_clean") - col("prediction")) / col("prix_clean") * 100.0, 2).alias("erreur_pct"),
            current_timestamp().alias("created_at")
        )

        pred_to_save.write \
            .format("jdbc") \
            .option("url", JDBC_URL) \
            .option("dbtable", "gold_ml_predictions") \
            .option("user", POSTGRES_USER) \
            .option("password", POSTGRES_PASSWORD) \
            .option("driver", "org.postgresql.Driver") \
            .mode("overwrite") \
            .save()

        print(f"✅ Saved {test_count} predictions to PostgreSQL.")

        # Show sample prediction comparisons
        print("\n🔍 Sample Prediction vs Actual Price:")
        pred_to_save.select("marque", "annee", "km_clean", "prix_reel", "prix_predit", "difference", "erreur_pct") \
            .show(10, truncate=False)

        # 12. Log Lineage to PostgreSQL
        log_lineage(
            pipeline="ml_price_prediction",
            source=SILVER_PATH,
            destination=f"postgres:gold_ml_predictions & mlflow:rf_model",
            nb_records=test_count,
            status="SUCCESS",
            message=f"RandomForest: R2={r2:.4f}, RMSE={rmse:,.0f} MAD, MAE={mae:,.0f} MAD",
        )

        print("=" * 70)
        print("✅ ML PRICE PREDICTION PIPELINE COMPLETED SUCCESSFULLY")
        print("=" * 70 + "\n")

    except Exception as e:
        print(f"❌ Error in ml_price_prediction: {e}", file=sys.stderr)
        log_lineage("ml_price_prediction", SILVER_PATH, "gold_ml_predictions", 0, "FAILED", str(e))
        raise
    finally:
        if should_stop_spark and spark is not None:
            spark.stop()


if __name__ == "__main__":
    run_ml_price_prediction()
