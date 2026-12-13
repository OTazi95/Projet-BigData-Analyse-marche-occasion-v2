"""
Bronze to Silver ETL Pipeline
-----------------------------
Reads raw Bronze JSON data from MinIO (s3a://bronze/auto/), performs schema unification,
data cleaning, deduplication, brand extraction, validation, and writes the curated data
to MinIO as Delta Lake (s3a://silver/auto/) partitioned by source.
Logs lineage metadata to PostgreSQL.
"""

import os
import sys
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, trim, lower, regexp_replace, split,
    concat_ws, current_timestamp, coalesce, length, count,
    avg, min, max, round as spark_round
)
from pyspark.sql.types import (
    StringType, IntegerType, LongType, DoubleType, TimestampType
)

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

BRONZE_PATH = "s3a://bronze/auto/"
SILVER_PATH = "s3a://silver/auto/"
LOCAL_BRONZE_DIR = "/tmp/lakehouse/bronze/auto"
LOCAL_SILVER_DIR = "/tmp/lakehouse/silver/auto"

# 20 reference automobile brands in Morocco
CANONICAL_BRANDS = [
    ("Volkswagen", r"(?i)\b(volkswagen|vw)\b"),
    ("Mercedes",   r"(?i)\b(mercedes|mercedes-benz)\b"),
    ("Citroën",    r"(?i)\b(citro[ëe]n)\b"),
    ("Dacia",      r"(?i)\b(dacia)\b"),
    ("Renault",    r"(?i)\b(renault)\b"),
    ("Toyota",     r"(?i)\b(toyota)\b"),
    ("Hyundai",    r"(?i)\b(hyundai)\b"),
    ("Ford",       r"(?i)\b(ford)\b"),
    ("BMW",        r"(?i)\b(bmw)\b"),
    ("Peugeot",    r"(?i)\b(peugeot)\b"),
    ("Seat",       r"(?i)\b(seat)\b"),
    ("Skoda",      r"(?i)\b(skoda)\b"),
    ("Audi",       r"(?i)\b(audi)\b"),
    ("Fiat",       r"(?i)\b(fiat)\b"),
    ("Kia",        r"(?i)\b(kia)\b"),
    ("Nissan",     r"(?i)\b(nissan)\b"),
    ("Honda",      r"(?i)\b(honda)\b"),
    ("Suzuki",     r"(?i)\b(suzuki)\b"),
    ("Mitsubishi", r"(?i)\b(mitsubishi)\b"),
    ("Mazda",      r"(?i)\b(mazda)\b"),
]


def create_spark_session(app_name="BronzeToSilver_Auto") -> SparkSession:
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


def col_or_null(df, col_name: str, data_type=StringType()):
    """Returns column if it exists in df, otherwise returns null literal cast to data_type."""
    if col_name in df.columns:
        return col(col_name)
    return lit(None).cast(data_type)


def transform_bronze_to_silver(spark: SparkSession = None) -> int:
    """
    Main ETL logic from Bronze to Silver:
    - Reads JSON from s3a://bronze/auto/
    - Unifies Kaggle CSV schema and scraper JSON schema
    - Cleans prix, kilometrage, titre, year
    - Extracts marque for 20 brands
    - Deduplicates records
    - Writes to Delta Lake s3a://silver/auto/ partitioned by source
    - Logs lineage and prints statistics
    """
    should_stop_spark = False
    if spark is None:
        spark = create_spark_session()
        should_stop_spark = True

    print("\n" + "=" * 70)
    print("🚀 STARTING BRONZE TO SILVER PIPELINE")
    print(f"📥 Source Bronze: {BRONZE_PATH}")
    print(f"📤 Target Silver: {SILVER_PATH}")
    print("=" * 70)

    try:
        # 1. Fetch Bronze JSON files from MinIO & read via Spark
        from minio_delta_sync import download_prefix_from_minio, sync_dir_to_minio
        nb_files = download_prefix_from_minio("bronze", "auto/", LOCAL_BRONZE_DIR)
        print(f"📦 Synced {nb_files} Bronze files from MinIO (s3://bronze/auto/).")
        if nb_files == 0:
            log_lineage("bronze_to_silver", BRONZE_PATH, SILVER_PATH, 0, "SUCCESS", "No files in Bronze")
            return 0

        try:
            raw_df = (
                spark.read
                .option("recursiveFileLookup", "true")
                .option("multiLine", "true")
                .option("mode", "PERMISSIVE")
                .json(LOCAL_BRONZE_DIR)
            )
            raw_count = raw_df.count()
            print(f"📥 Read {raw_count} raw records from Bronze.")
        except Exception as read_err:
            print(f"⚠️ Could not read from {BRONZE_PATH} (possibly empty): {read_err}")
            log_lineage("bronze_to_silver", BRONZE_PATH, SILVER_PATH, 0, "FAILED", str(read_err))
            return 0

        if raw_count == 0:
            print("⚠️ Bronze path contains 0 records. Exiting.")
            log_lineage("bronze_to_silver", BRONZE_PATH, SILVER_PATH, 0, "SUCCESS", "No records found in Bronze")
            return 0

        # 2. Unify schemas: handle scraper JSON keys and Kaggle CSV keys
        # Scraper keys: source, titre, marque, modele, annee, prix, kilometrage, carburant, boite, localisation, url, scraped_at
        # Kaggle keys: source, title, brand, model, year, price, mileage, fuel, gearbox, city, fiscal_power, origin, equipment_count
        titre_col = coalesce(col_or_null(raw_df, "titre"), col_or_null(raw_df, "title"))
        prix_raw_col = coalesce(
            col_or_null(raw_df, "prix_numerique"),
            col_or_null(raw_df, "prix"),
            col_or_null(raw_df, "price")
        )
        km_raw_col = coalesce(
            col_or_null(raw_df, "kilometrage"),
            col_or_null(raw_df, "mileage"),
            col_or_null(raw_df, "km")
        )
        annee_raw_col = coalesce(col_or_null(raw_df, "annee"), col_or_null(raw_df, "year"))
        carburant_col = coalesce(col_or_null(raw_df, "carburant"), col_or_null(raw_df, "fuel"))
        boite_col = coalesce(
            col_or_null(raw_df, "boite"),
            col_or_null(raw_df, "boite_vitesse"),
            col_or_null(raw_df, "gearbox")
        )
        localisation_col = coalesce(
            col_or_null(raw_df, "localisation"),
            col_or_null(raw_df, "city"),
            col_or_null(raw_df, "ville")
        )
        marque_raw_col = coalesce(col_or_null(raw_df, "marque"), col_or_null(raw_df, "brand"))
        modele_col = coalesce(col_or_null(raw_df, "modele"), col_or_null(raw_df, "model"))
        source_col = coalesce(col_or_null(raw_df, "source"), lit("unknown"))
        url_col = col_or_null(raw_df, "url")
        scraped_at_col = coalesce(
            col_or_null(raw_df, "scraped_at"),
            col_or_null(raw_df, "date_publication")
        )
        puissance_cv_col = coalesce(
            col_or_null(raw_df, "puissance_cv"),
            col_or_null(raw_df, "fiscal_power")
        )
        couleur_col = col_or_null(raw_df, "couleur")
        etat_col = col_or_null(raw_df, "etat")

        unified_df = raw_df.select(
            titre_col.alias("titre"),
            prix_raw_col.alias("prix_raw"),
            km_raw_col.alias("km_raw"),
            annee_raw_col.alias("annee_raw"),
            carburant_col.alias("carburant"),
            boite_col.alias("boite"),
            localisation_col.alias("localisation"),
            marque_raw_col.alias("marque_raw"),
            modele_col.alias("modele"),
            source_col.alias("source"),
            url_col.alias("url"),
            scraped_at_col.alias("scraped_at"),
            puissance_cv_col.alias("puissance_cv"),
            couleur_col.alias("couleur"),
            etat_col.alias("etat"),
        )

        # 3. Filter out rows where titre is null or empty
        df = unified_df.filter(col("titre").isNotNull() & (trim(col("titre")) != ""))

        # 4. Deduplication by url (or titre+source+scraped_at if no url)
        dedup_key = when(
            col("url").isNotNull() & (trim(col("url")) != ""),
            trim(col("url"))
        ).otherwise(
            concat_ws("||", trim(lower(col("titre"))), lower(col("source")), coalesce(col("scraped_at").cast("string"), lit("")))
        )
        df = df.withColumn("_dedup_id", dedup_key).dropDuplicates(["_dedup_id"]).drop("_dedup_id")

        # 5. Clean prix: strip trailing .0 if float string, extract digits -> cast to Long
        prix_no_dec = regexp_replace(col("prix_raw").cast(StringType()), r"\.0+$", "")
        clean_digits_prix = regexp_replace(prix_no_dec, r"[^\d]", "")
        df = df.withColumn(
            "prix_clean",
            when(length(clean_digits_prix) > 0, clean_digits_prix.cast(LongType())).otherwise(lit(None).cast(LongType()))
        )

        # 6. Clean kilometrage: handle ranges like '20 000 - 24 999' without concatenating bounds
        km_first_part = split(regexp_replace(col("km_raw").cast(StringType()), r"\.0+$", ""), "-").getItem(0)
        clean_digits_km = regexp_replace(km_first_part, r"[^\d]", "")
        df = df.withColumn(
            "km_clean",
            when(length(clean_digits_km) > 0, clean_digits_km.cast(LongType())).otherwise(lit(None).cast(LongType()))
        )
        df = df.filter(col("km_clean").isNull() | ((col("km_clean") >= 0) & (col("km_clean") <= 1000000)))

        # 7. Extract/normalize marque while preserving real brands (Alfa Romeo, Porsche, Land Rover, etc.)
        extracted_marque_expr = lit(None).cast(StringType())
        for brand_name, pattern in reversed(CANONICAL_BRANDS):
            extracted_marque_expr = when(col("titre").rlike(pattern), lit(brand_name)).otherwise(extracted_marque_expr)

        raw_marque_expr = lit(None).cast(StringType())
        for brand_name, pattern in reversed(CANONICAL_BRANDS):
            raw_marque_expr = when(col("marque_raw").rlike(pattern), lit(brand_name)).otherwise(raw_marque_expr)

        final_marque = coalesce(
            raw_marque_expr,
            when(col("marque_raw").isNotNull() & (trim(col("marque_raw")) != ""), trim(col("marque_raw"))),
            extracted_marque_expr,
            lit("Autre")
        )
        df = df.withColumn("marque", final_marque)

        # 8. Normalize titre: trim and collapse multiple whitespaces (keep real casing)
        df = df.withColumn("titre", trim(regexp_replace(col("titre"), r"\s+", " ")))

        # 9. Clean and validate year (filter: 1990 <= annee <= 2026 or null)
        clean_digits_year = regexp_replace(col("annee_raw").cast(StringType()), r"[^\d]", "")
        df = df.withColumn(
            "annee",
            when(length(clean_digits_year) > 0, clean_digits_year.cast(IntegerType())).otherwise(lit(None).cast(IntegerType()))
        )
        df = df.filter(col("annee").isNull() | ((col("annee") >= 1990) & (col("annee") <= 2026)))

        # 10. Validate prix: prix_clean > 0 and prix_clean < 5000000 or null
        df = df.filter(col("prix_clean").isNull() | ((col("prix_clean") > 0) & (col("prix_clean") < 5000000)))

        # 11. Normalize categorical fields
        df = df.withColumn(
            "carburant",
            coalesce(when(trim(col("carburant")) != "", trim(col("carburant"))), lit("Inconnu"))
        ).withColumn(
            "boite",
            coalesce(when(trim(col("boite")) != "", trim(col("boite"))), lit("Inconnu"))
        ).withColumn(
            "localisation",
            coalesce(when(trim(col("localisation")) != "", trim(col("localisation"))), lit("Inconnu"))
        )

        # 12. Add processed_at timestamp
        df = df.withColumn("processed_at", current_timestamp())

        # Select final Silver columns
        silver_df = df.select(
            col("titre"),
            col("marque"),
            col("modele"),
            col("prix_clean"),
            col("km_clean"),
            col("annee"),
            col("carburant"),
            col("boite"),
            col("localisation"),
            col("source"),
            col("url"),
            col("scraped_at"),
            col("puissance_cv"),
            col("couleur"),
            col("etat"),
            col("processed_at"),
        )

        final_count = silver_df.count()
        print(f"✨ Successfully transformed and cleaned {final_count} records for Silver.")

        # 13. Write output as Delta Lake partitioned by source & sync to MinIO
        print(f"💾 Writing Delta Lake dataset to: {SILVER_PATH} (partitioned by source)")
        (
            silver_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("source")
            .save(LOCAL_SILVER_DIR)
        )
        up_count = sync_dir_to_minio(LOCAL_SILVER_DIR, "silver", "auto", clean_remote=True)
        print(f"☁️ Synced {up_count} Delta Lake files (_delta_log + parquet) to MinIO s3://silver/auto/")

        # 14. Log lineage to PostgreSQL
        log_lineage(
            pipeline="bronze_to_silver",
            source=BRONZE_PATH,
            destination=SILVER_PATH,
            nb_records=final_count,
            status="SUCCESS",
            message=f"Cleaned {final_count}/{raw_count} records. Delta partitioned by source.",
        )

        # 15. Print summary statistics
        print("\n" + "-" * 50)
        print("📊 SILVER SUMMARY STATISTICS")
        print("-" * 50)
        print(f"Total cleaned records: {final_count}")

        print("\nBreakdown by Source:")
        silver_df.groupBy("source").count().orderBy(col("count").desc()).show(10, truncate=False)

        print("\nTop 10 Brands:")
        silver_df.groupBy("marque").count().orderBy(col("count").desc()).show(10, truncate=False)

        print("\nPrice Statistics (MAD):")
        silver_df.select(
            count("prix_clean").alias("nb_with_price"),
            min("prix_clean").alias("min_price"),
            spark_round(avg("prix_clean"), 2).alias("avg_price"),
            max("prix_clean").alias("max_price")
        ).show(truncate=False)

        print("=" * 70)
        print("✅ BRONZE TO SILVER PIPELINE COMPLETED")
        print("=" * 70 + "\n")
        return final_count

    except Exception as e:
        print(f"❌ Error in bronze_to_silver: {e}", file=sys.stderr)
        log_lineage("bronze_to_silver", BRONZE_PATH, SILVER_PATH, 0, "FAILED", str(e))
        raise
    finally:
        if should_stop_spark and spark is not None:
            spark.stop()


if __name__ == "__main__":
    transform_bronze_to_silver()