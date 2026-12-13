"""
Silver to Gold ETL & Analytics Pipeline
----------------------------------------
Reads curated Silver Delta Lake tables from MinIO (s3a://silver/auto/), creates Spark SQL
temp views, computes aggregated dimensional models and OLAP cubes using Spark SQL,
writes analytics datasets to PostgreSQL via JDBC, saves Gold Delta tables to MinIO
(s3a://gold/annonces/), and logs data lineage.
"""

import os
import sys
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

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

SILVER_PATH = "s3a://silver/auto/"
GOLD_ANNONCES_PATH = "s3a://gold/annonces/"
LOCAL_SILVER_DIR = "/tmp/lakehouse/silver/auto"
LOCAL_GOLD_DIR = "/tmp/lakehouse/gold/annonces"

JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
DB_PROPERTIES = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver"
}


def create_spark_session(app_name="SilverToGold_Auto") -> SparkSession:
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
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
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


def ensure_postgres_tables():
    """Ensures target PostgreSQL warehouse tables exist before writes."""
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
            CREATE TABLE IF NOT EXISTS gold_annonces (
                id              SERIAL PRIMARY KEY,
                titre           TEXT,
                marque          VARCHAR(100),
                prix            INTEGER,
                kilometrage     INTEGER,
                annee           INTEGER,
                carburant       VARCHAR(50),
                source          VARCHAR(100),
                url             TEXT UNIQUE,
                localisation    VARCHAR(100),
                langue          VARCHAR(20),
                processed_at    TIMESTAMP
            );

            ALTER TABLE gold_annonces ADD COLUMN IF NOT EXISTS modele VARCHAR(100);
            ALTER TABLE gold_annonces ADD COLUMN IF NOT EXISTS boite_vitesse VARCHAR(50);

            CREATE TABLE IF NOT EXISTS gold_prix_par_marque (
                id          SERIAL PRIMARY KEY,
                marque      VARCHAR(100),
                prix_moyen  FLOAT,
                prix_min    INTEGER,
                prix_max    INTEGER,
                nb_annonces INTEGER,
                updated_at  TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS gold_prix_par_ville (
                id           SERIAL PRIMARY KEY,
                localisation VARCHAR(100),
                prix_moyen   FLOAT,
                prix_min     INTEGER,
                prix_max     INTEGER,
                nb_annonces  INTEGER,
                updated_at   TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS gold_prix_par_annee (
                id          SERIAL PRIMARY KEY,
                annee       INTEGER,
                prix_moyen  FLOAT,
                nb_annonces INTEGER,
                updated_at  TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS gold_annonces_par_source (
                id          SERIAL PRIMARY KEY,
                source      VARCHAR(100),
                nb_annonces INTEGER,
                updated_at  TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS gold_annonces_par_carburant (
                id          SERIAL PRIMARY KEY,
                carburant   VARCHAR(50),
                nb_annonces INTEGER,
                updated_at  TIMESTAMP
            );
        """)
        conn.commit()
        cur.close()
        conn.close()
        print("✅ PostgreSQL Gold schema verified.")
    except Exception as e:
        print(f"⚠️ Warning: Could not verify PostgreSQL tables: {e}")


def upsert_gold_annonces_to_postgres(spark: SparkSession, gold_annonces_df):
    """
    Writes gold_annonces to a staging table in PostgreSQL and executes an upsert
    into gold_annonces ON CONFLICT (url) DO UPDATE.
    """
    staging_table = "stage_gold_annonces"
    print(f"🔄 Staging {gold_annonces_df.count()} annonces to PostgreSQL table '{staging_table}'...")

    # Write to staging table via JDBC
    gold_annonces_df.write \
        .format("jdbc") \
        .option("url", JDBC_URL) \
        .option("dbtable", staging_table) \
        .option("user", POSTGRES_USER) \
        .option("password", POSTGRES_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()

    # Execute UPSERT in PostgreSQL
    import psycopg2
    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        database=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )
    cur = conn.cursor()
    upsert_sql = f"""
        INSERT INTO gold_annonces (
            titre, marque, modele, prix, kilometrage, annee, carburant, boite_vitesse,
            source, url, localisation, langue, processed_at
        )
        SELECT 
            titre, marque, modele, prix, kilometrage, annee, carburant, boite_vitesse,
            source, url, localisation, langue, processed_at
        FROM {staging_table}
        ON CONFLICT (url) DO UPDATE SET
            titre         = EXCLUDED.titre,
            marque        = EXCLUDED.marque,
            modele        = EXCLUDED.modele,
            prix          = EXCLUDED.prix,
            kilometrage   = EXCLUDED.kilometrage,
            annee         = EXCLUDED.annee,
            carburant     = EXCLUDED.carburant,
            boite_vitesse = EXCLUDED.boite_vitesse,
            source        = EXCLUDED.source,
            localisation  = EXCLUDED.localisation,
            langue        = EXCLUDED.langue,
            processed_at  = EXCLUDED.processed_at;

        DROP TABLE IF EXISTS {staging_table};
    """
    cur.execute(upsert_sql)
    conn.commit()
    cur.close()
    conn.close()
    print("✅ Successfully upserted annonces into PostgreSQL 'gold_annonces'.")


def run_silver_to_gold(spark: SparkSession = None) -> int:
    """
    Main Gold processing function:
    - Loads Silver Delta Lake table
    - Demonstrates Spark SQL queries and cube views
    - Computes aggregated analytics:
      * gold_annonces
      * gold_prix_par_marque
      * gold_prix_par_ville
      * gold_prix_par_annee
      * gold_annonces_par_source
      * gold_annonces_par_carburant
      * gold_cube_marque_carburant_annee (Spark SQL CUBE)
    - Saves gold_annonces to Delta Lake (s3a://gold/annonces/)
    - Writes all tables to PostgreSQL via JDBC
    - Logs lineage and prints statistics
    """
    should_stop_spark = False
    if spark is None:
        spark = create_spark_session()
        should_stop_spark = True

    print("\n" + "=" * 70)
    print("🚀 STARTING SILVER TO GOLD PIPELINE")
    print(f"📥 Source Silver: {SILVER_PATH}")
    print(f"📤 Target Gold Delta: {GOLD_ANNONCES_PATH}")
    print(f"📤 Target PostgreSQL: {JDBC_URL}")
    print("=" * 70)

    try:
        ensure_postgres_tables()

        # 1. Sync Silver from MinIO if needed & read Delta Lake
        from minio_delta_sync import download_prefix_from_minio, sync_dir_to_minio
        if not os.path.exists(os.path.join(LOCAL_SILVER_DIR, "_delta_log")):
            download_prefix_from_minio("silver", "auto/", LOCAL_SILVER_DIR)
        print(f"📖 Reading Silver Delta table from: {SILVER_PATH}")
        silver_df = spark.read.format("delta").load(LOCAL_SILVER_DIR)
        silver_count = silver_df.count()
        print(f"📥 Loaded {silver_count} records from Silver.")

        if silver_count == 0:
            print("⚠️ Silver table is empty. Exiting.")
            log_lineage("silver_to_gold", SILVER_PATH, GOLD_ANNONCES_PATH, 0, "SUCCESS", "Silver table was empty")
            return 0

        # 2. Register temporary view for Spark SQL CDC and analytics
        silver_df.createOrReplaceTempView("silver_annonces")
        print("🔍 Registered Spark SQL temp view: 'silver_annonces'")

        # -------------------------------------------------------------
        # 3. Spark SQL Analytic Queries
        # -------------------------------------------------------------

        # Gold 1: gold_annonces
        # Generate synthetic unique URL if url is null to ensure deterministic upsert
        gold_annonces_query = """
        SELECT 
            titre,
            marque,
            modele,
            CAST(prix_clean AS INT) AS prix,
            CAST(km_clean AS INT) AS kilometrage,
            CAST(annee AS INT) AS annee,
            COALESCE(carburant, 'Inconnu') AS carburant,
            COALESCE(boite, 'Inconnu') AS boite_vitesse,
            COALESCE(source, 'unknown') AS source,
            COALESCE(
                NULLIF(TRIM(url), ''),
                CONCAT('synth://', MD5(CONCAT_WS('|', titre, source, COALESCE(CAST(scraped_at AS STRING), ''))))
            ) AS url,
            COALESCE(localisation, 'Inconnu') AS localisation,
            'fr' AS langue,
            COALESCE(processed_at, CURRENT_TIMESTAMP()) AS processed_at
        FROM silver_annonces
        """
        gold_annonces_df = spark.sql(gold_annonces_query)

        # Gold 2: gold_prix_par_marque (avg, min, max, count)
        prix_par_marque_query = """
        SELECT 
            marque,
            ROUND(AVG(prix_clean), 2) AS prix_moyen,
            CAST(MIN(prix_clean) AS INT) AS prix_min,
            CAST(MAX(prix_clean) AS INT) AS prix_max,
            CAST(COUNT(*) AS INT) AS nb_annonces,
            CURRENT_TIMESTAMP() AS updated_at
        FROM silver_annonces
        WHERE prix_clean IS NOT NULL
        GROUP BY marque
        ORDER BY nb_annonces DESC
        """
        gold_prix_par_marque_df = spark.sql(prix_par_marque_query)

        # Gold 3: gold_prix_par_ville (avg, min, max, count)
        prix_par_ville_query = """
        SELECT 
            COALESCE(NULLIF(TRIM(localisation), ''), 'Inconnu') AS localisation,
            ROUND(AVG(prix_clean), 2) AS prix_moyen,
            CAST(MIN(prix_clean) AS INT) AS prix_min,
            CAST(MAX(prix_clean) AS INT) AS prix_max,
            CAST(COUNT(*) AS INT) AS nb_annonces,
            CURRENT_TIMESTAMP() AS updated_at
        FROM silver_annonces
        WHERE prix_clean IS NOT NULL
        GROUP BY localisation
        ORDER BY nb_annonces DESC
        """
        gold_prix_par_ville_df = spark.sql(prix_par_ville_query)

        # Gold 4: gold_prix_par_annee (avg, count)
        prix_par_annee_query = """
        SELECT 
            CAST(annee AS INT) AS annee,
            ROUND(AVG(prix_clean), 2) AS prix_moyen,
            CAST(COUNT(*) AS INT) AS nb_annonces,
            CURRENT_TIMESTAMP() AS updated_at
        FROM silver_annonces
        WHERE annee IS NOT NULL AND prix_clean IS NOT NULL
        GROUP BY annee
        ORDER BY annee DESC
        """
        gold_prix_par_annee_df = spark.sql(prix_par_annee_query)

        # Gold 5: gold_annonces_par_source (count)
        annonces_par_source_query = """
        SELECT 
            COALESCE(source, 'Inconnu') AS source,
            CAST(COUNT(*) AS INT) AS nb_annonces,
            CURRENT_TIMESTAMP() AS updated_at
        FROM silver_annonces
        GROUP BY source
        ORDER BY nb_annonces DESC
        """
        gold_annonces_par_source_df = spark.sql(annonces_par_source_query)

        # Gold 6: gold_annonces_par_carburant (count)
        annonces_par_carburant_query = """
        SELECT 
            COALESCE(carburant, 'Inconnu') AS carburant,
            CAST(COUNT(*) AS INT) AS nb_annonces,
            CURRENT_TIMESTAMP() AS updated_at
        FROM silver_annonces
        GROUP BY carburant
        ORDER BY nb_annonces DESC
        """
        gold_annonces_par_carburant_df = spark.sql(annonces_par_carburant_query)

        # -------------------------------------------------------------
        # 4. Spark SQL Multi-dimensional Cube (GROUPING SETS / CUBE)
        # -------------------------------------------------------------
        print("🧊 Building Spark SQL OLAP Cube View (marque × carburant × annee)...")
        cube_view_query = """
        CREATE OR REPLACE TEMP VIEW gold_cube_marque_carburant_annee AS
        SELECT 
            COALESCE(marque, 'ALL_MARQUES') AS marque,
            COALESCE(carburant, 'ALL_CARBURANTS') AS carburant,
            COALESCE(CAST(annee AS STRING), 'ALL_YEARS') AS annee,
            ROUND(AVG(prix_clean), 2) AS avg_price,
            CAST(COUNT(*) AS INT) AS nb_annonces
        FROM silver_annonces
        WHERE prix_clean IS NOT NULL
        GROUP BY CUBE(marque, carburant, annee)
        """
        spark.sql(cube_view_query)

        # -------------------------------------------------------------
        # 5. Write Gold Annonces to Delta Lake (MinIO)
        # -------------------------------------------------------------
        print(f"💾 Saving gold_annonces as Delta Lake to: {GOLD_ANNONCES_PATH}")
        (
            gold_annonces_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(LOCAL_GOLD_DIR)
        )
        up_gold = sync_dir_to_minio(LOCAL_GOLD_DIR, "gold", "annonces", clean_remote=True)
        print(f"☁️ Synced {up_gold} Gold Delta files to MinIO s3://gold/annonces/")

        # -------------------------------------------------------------
        # 6. Write Gold Annonces to PostgreSQL (Upsert via Temp/Staging View)
        # -------------------------------------------------------------
        upsert_gold_annonces_to_postgres(spark, gold_annonces_df)

        # -------------------------------------------------------------
        # 7. Write Aggregates to PostgreSQL via JDBC (Overwrite Mode)
        # -------------------------------------------------------------
        aggregates = [
            ("gold_prix_par_marque", gold_prix_par_marque_df),
            ("gold_prix_par_ville", gold_prix_par_ville_df),
            ("gold_prix_par_annee", gold_prix_par_annee_df),
            ("gold_annonces_par_source", gold_annonces_par_source_df),
            ("gold_annonces_par_carburant", gold_annonces_par_carburant_df),
        ]

        for table_name, agg_df in aggregates:
            print(f"📊 Writing aggregate table '{table_name}' to PostgreSQL (JDBC overwrite)...")
            (
                agg_df.write
                .format("jdbc")
                .option("url", JDBC_URL)
                .option("dbtable", table_name)
                .option("user", POSTGRES_USER)
                .option("password", POSTGRES_PASSWORD)
                .option("driver", "org.postgresql.Driver")
                .mode("overwrite")
                .save()
            )

        # -------------------------------------------------------------
        # 8. Log Lineage to PostgreSQL
        # -------------------------------------------------------------
        total_gold_records = gold_annonces_df.count()
        log_lineage(
            pipeline="silver_to_gold",
            source=SILVER_PATH,
            destination=f"{GOLD_ANNONCES_PATH} & postgres:{POSTGRES_DB}",
            nb_records=total_gold_records,
            status="SUCCESS",
            message=f"Generated 5 aggregate tables and gold_annonces with {total_gold_records} records.",
        )

        # -------------------------------------------------------------
        # 9. Print Final Statistics
        # -------------------------------------------------------------
        print("\n" + "-" * 60)
        print("🏆 GOLD ANALYTICS SUMMARY")
        print("-" * 60)

        print("\nTop 5 Brands by Volume & Price:")
        gold_prix_par_marque_df.show(5, truncate=False)

        print("\nTop 5 Cities by Listings:")
        gold_prix_par_ville_df.show(5, truncate=False)

        print("\nListings by Fuel Type:")
        gold_annonces_par_carburant_df.show(truncate=False)

        print("\nListings by Data Source:")
        gold_annonces_par_source_df.show(truncate=False)

        print("\nSample from Multi-dimensional CUBE view (marque x carburant x annee):")
        spark.sql("""
            SELECT marque, carburant, annee, avg_price, nb_annonces
            FROM gold_cube_marque_carburant_annee
            WHERE marque != 'ALL_MARQUES' AND carburant != 'ALL_CARBURANTS' AND annee != 'ALL_YEARS'
            ORDER BY nb_annonces DESC
            LIMIT 5
        """).show(truncate=False)

        print("=" * 70)
        print("✅ SILVER TO GOLD PIPELINE COMPLETED SUCCESSFULLY")
        print("=" * 70 + "\n")
        return total_gold_records

    except Exception as e:
        print(f"❌ Error in silver_to_gold: {e}", file=sys.stderr)
        log_lineage("silver_to_gold", SILVER_PATH, GOLD_ANNONCES_PATH, 0, "FAILED", str(e))
        raise
    finally:
        if should_stop_spark and spark is not None:
            spark.stop()


# Backward compatibility helpers for Airflow DAGs if imported directly
def load_silver():
    """Loads silver dataset as a DataFrame (used in Airflow DAGs)."""
    spark = create_spark_session("Airflow_LoadSilver")
    return spark.read.format("delta").load(SILVER_PATH)


def build_gold_tables(df=None):
    """Builds gold tables (callable from Airflow DAGs)."""
    return run_silver_to_gold()


if __name__ == "__main__":
    run_silver_to_gold()