"""
data_catalog.py — Catalogue de Métadonnées et Gouvernance RGPD
---------------------------------------------------------------
Implémente le catalogue de données requis par le cahier des charges.
Enregistre les métadonnées de chaque dataset, assure la traçabilité
et documente les mesures RGPD appliquées.

Tables créées dans PostgreSQL :
  - data_catalog     : métadonnées des datasets
  - data_lineage     : traçabilité des transformations (existant, amélioré)
  - rgpd_compliance  : registre des traitements RGPD
"""

import psycopg2
from datetime import datetime

DB_CONFIG = {
    "host": "postgres",
    "port": 5432,
    "database": "auto_warehouse",
    "user": "admin",
    "password": "admin",
}

# ── Création des tables de gouvernance ──────────────────────────────────────────
CREATE_CATALOG_TABLE = """
CREATE TABLE IF NOT EXISTS data_catalog (
    id              SERIAL PRIMARY KEY,
    dataset_name    VARCHAR(100) UNIQUE NOT NULL,
    layer           VARCHAR(20) NOT NULL,       -- bronze / silver / gold
    source          VARCHAR(200),
    format          VARCHAR(50),                -- json / delta / parquet / csv
    location        VARCHAR(300),
    description     TEXT,
    owner           VARCHAR(100),
    nb_records      INTEGER DEFAULT 0,
    nb_columns      INTEGER DEFAULT 0,
    size_mb         FLOAT DEFAULT 0,
    tags            TEXT[],                     -- ['automobile', 'maroc', 'prix']
    is_pii          BOOLEAN DEFAULT FALSE,      -- contient des données personnelles?
    rgpd_measure    TEXT,                       -- mesure RGPD appliquée
    created_at      TIMESTAMP DEFAULT NOW(),
    updated_at      TIMESTAMP DEFAULT NOW()
);
"""

CREATE_RGPD_TABLE = """
CREATE TABLE IF NOT EXISTS rgpd_compliance (
    id              SERIAL PRIMARY KEY,
    dataset_name    VARCHAR(100),
    data_category   VARCHAR(100),               -- 'public_listing' / 'personal' / 'anonymous'
    legal_basis     VARCHAR(200),               -- base légale du traitement
    retention_days  INTEGER DEFAULT 365,
    anonymization   VARCHAR(200),               -- méthode d'anonymisation
    data_subjects   VARCHAR(200),               -- qui est concerné
    dpo_approved    BOOLEAN DEFAULT TRUE,
    created_at      TIMESTAMP DEFAULT NOW()
);
"""

CREATE_LINEAGE_TABLE = """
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
"""

# ── Catalogue initial des datasets du projet ────────────────────────────────────
INITIAL_CATALOG = [
    {
        "dataset_name": "bronze_avito_raw",
        "layer": "bronze",
        "source": "avito.ma (via Kaggle Morocco Cars Dataset)",
        "format": "json",
        "location": "s3a://bronze/auto/avito/",
        "description": "Annonces automobiles brutes d'Avito.ma. Données publiques du marché automobile marocain. ~100 000 annonces issues du dataset Kaggle/Mendeley MUCars 2024.",
        "owner": "Team BigData — Omar Tazi (Ingestion)",
        "tags": ["automobile", "maroc", "avito", "occasion", "bronze"],
        "is_pii": False,
        "rgpd_measure": "Données publiques d'annonces. URLs hachées pour éviter le suivi individuel des annonceurs.",
    },
    {
        "dataset_name": "bronze_wandaloo_raw",
        "layer": "bronze",
        "source": "wandaloo.com (scraping HTTP réel + enrichissement dataset)",
        "format": "json",
        "location": "s3a://bronze/auto/wandaloo/",
        "description": "Annonces automobiles brutes de Wandaloo.com. Données publiques du marché automobile marocain.",
        "owner": "Team BigData — Meriam Erragragui (Lakehouse & Qualité)",
        "tags": ["automobile", "maroc", "wandaloo", "occasion", "bronze"],
        "is_pii": False,
        "rgpd_measure": "Données publiques d'annonces classifiées. Pas de données personnelles identifiables.",
    },
    {
        "dataset_name": "bronze_kafka_stream",
        "layer": "bronze",
        "source": "Kafka topic 'auto-annonces' (replay dataset réel temps réel)",
        "format": "delta",
        "location": "s3a://bronze/auto/stream/",
        "description": "Flux temps réel d'annonces automobiles via Kafka Structured Streaming. Rejoue le dataset réel pour simuler CDC (nouvelles annonces). Speed Path de l'architecture Lambda.",
        "owner": "Team BigData — Wissal Lmhal (Orchestration & Visualisation)",
        "tags": ["automobile", "maroc", "streaming", "kafka", "cdc", "bronze"],
        "is_pii": False,
        "rgpd_measure": "Flux de données publiques. Timestamps d'ingestion conservés 7 jours dans Kafka.",
    },
    {
        "dataset_name": "silver_auto_clean",
        "layer": "silver",
        "source": "bronze_avito_raw + bronze_wandaloo_raw + bronze_kafka_stream",
        "format": "delta",
        "location": "s3a://silver/auto/",
        "description": "Données automobiles nettoyées, dédupliquées et normalisées. Schéma unifié (20 marques canoniques, prix en MAD, km numériques). Validées par Great Expectations.",
        "owner": "Team BigData — Meriam Erragragui",
        "tags": ["automobile", "maroc", "silver", "clean", "delta"],
        "is_pii": False,
        "rgpd_measure": "Nettoyage complet. Aucune donnée personnelle. Localisation au niveau ville uniquement.",
    },
    {
        "dataset_name": "gold_annonces",
        "layer": "gold",
        "source": "silver_auto_clean",
        "format": "delta + postgresql",
        "location": "s3a://gold/annonces/ + postgres:auto_warehouse.gold_annonces",
        "description": "Table principale Gold. Toutes les annonces enrichies avec langue détectée. Alimentée par Spark SQL. Consommée par le dashboard Streamlit.",
        "owner": "Team BigData — Wissal Lmhal",
        "tags": ["automobile", "maroc", "gold", "analytics", "dashboard"],
        "is_pii": False,
        "rgpd_measure": "Données agrégées et anonymisées. Pas d'identification individuelle possible.",
    },
    {
        "dataset_name": "gold_prix_par_marque",
        "layer": "gold",
        "source": "silver_auto_clean",
        "format": "postgresql",
        "location": "postgres:auto_warehouse.gold_prix_par_marque",
        "description": "Cube OLAP — Prix moyen/min/max par marque automobile. Généré par Spark SQL GROUP BY CUBE.",
        "owner": "Team BigData — Meriam Erragragui",
        "tags": ["automobile", "maroc", "gold", "olap", "prix", "marque"],
        "is_pii": False,
        "rgpd_measure": "Données agrégées. Aucun individu identifiable.",
    },
    {
        "dataset_name": "gold_ml_predictions",
        "layer": "gold",
        "source": "silver_auto_clean (via RandomForestRegressor Spark MLlib)",
        "format": "postgresql",
        "location": "postgres:auto_warehouse.gold_ml_predictions",
        "description": "Prédictions de prix générées par le modèle RandomForest. Inclut prix réel vs prédit, différence et % erreur. Tracé dans MLflow.",
        "owner": "Team BigData — Omar Tazi",
        "tags": ["automobile", "maroc", "gold", "ml", "prediction", "mlflow"],
        "is_pii": False,
        "rgpd_measure": "Prédictions sur données publiques. Modèle éthique — pas de biais personnel.",
    },
]

# ── Registre RGPD ───────────────────────────────────────────────────────────────
RGPD_REGISTRY = [
    {
        "dataset_name": "ALL_DATASETS",
        "data_category": "public_listing",
        "legal_basis": "Intérêt légitime (Art. 6.1.f RGPD) — Données publiques d'annonces classifiées en ligne",
        "retention_days": 365,
        "anonymization": "URLs hachées MD5. Localisation au niveau ville. Pas d'email/téléphone collecté.",
        "data_subjects": "Vendeurs de voitures sur Avito.ma et Wandaloo.com (données publiquement accessibles)",
        "dpo_approved": True,
    },
    {
        "dataset_name": "bronze_kafka_stream",
        "data_category": "public_listing",
        "legal_basis": "Intérêt légitime — Analyse de marché en temps réel",
        "retention_days": 7,
        "anonymization": "Rétention Kafka 7 jours. Pas de données personnelles dans le flux.",
        "data_subjects": "Annonceurs publics Avito.ma",
        "dpo_approved": True,
    },
]


def initialize_governance():
    """Crée les tables et remplit le catalogue de métadonnées."""
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    # Créer les tables
    cur.execute(CREATE_CATALOG_TABLE)
    cur.execute(CREATE_RGPD_TABLE)
    cur.execute(CREATE_LINEAGE_TABLE)
    conn.commit()
    print("✅ Tables de gouvernance créées (data_catalog, rgpd_compliance, data_lineage)")

    # Remplir le catalogue
    for entry in INITIAL_CATALOG:
        cur.execute("""
            INSERT INTO data_catalog (
                dataset_name, layer, source, format, location,
                description, owner, tags, is_pii, rgpd_measure, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (dataset_name) DO UPDATE SET
                nb_records  = data_catalog.nb_records,
                updated_at  = NOW()
        """, (
            entry["dataset_name"], entry["layer"], entry["source"],
            entry["format"], entry["location"], entry["description"],
            entry["owner"], entry["tags"], entry["is_pii"], entry["rgpd_measure"],
        ))

    # Remplir le registre RGPD
    for rgpd in RGPD_REGISTRY:
        cur.execute("""
            INSERT INTO rgpd_compliance (
                dataset_name, data_category, legal_basis,
                retention_days, anonymization, data_subjects, dpo_approved
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """, (
            rgpd["dataset_name"], rgpd["data_category"], rgpd["legal_basis"],
            rgpd["retention_days"], rgpd["anonymization"],
            rgpd["data_subjects"], rgpd["dpo_approved"],
        ))

    conn.commit()
    cur.close()
    conn.close()
    print("✅ Catalogue de métadonnées initialisé avec", len(INITIAL_CATALOG), "datasets")
    print("✅ Registre RGPD initialisé avec", len(RGPD_REGISTRY), "entrées")


def update_catalog_stats(dataset_name: str, nb_records: int, nb_columns: int = None, size_mb: float = None):
    """Met à jour les statistiques d'un dataset dans le catalogue."""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        cur.execute("""
            UPDATE data_catalog
            SET nb_records = %s,
                nb_columns = COALESCE(%s, nb_columns),
                size_mb    = COALESCE(%s, size_mb),
                updated_at = NOW()
            WHERE dataset_name = %s
        """, (nb_records, nb_columns, size_mb, dataset_name))
        conn.commit()
        cur.close()
        conn.close()
        print(f"📝 Catalogue mis à jour: {dataset_name} → {nb_records} enregistrements")
    except Exception as e:
        print(f"⚠️ Erreur mise à jour catalogue: {e}")


def log_lineage(pipeline: str, source: str, destination: str, nb_records: int, status: str, message: str = ""):
    """Enregistre une exécution de pipeline dans data_lineage."""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        cur.execute(CREATE_LINEAGE_TABLE)
        cur.execute("""
            INSERT INTO data_lineage (pipeline, source, destination, nb_records, status, message)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (pipeline, source, destination, nb_records, status, message))
        conn.commit()
        cur.close()
        conn.close()
        print(f"📝 Lignage: [{pipeline}] {source} → {destination} | {nb_records} enreg. | {status}")
    except Exception as e:
        print(f"⚠️ Erreur lignage: {e}")


def print_catalog():
    """Affiche le catalogue de données."""
    try:
        import pandas as pd
        conn = psycopg2.connect(**DB_CONFIG)
        df = pd.read_sql("""
            SELECT dataset_name, layer, format, nb_records, is_pii, updated_at
            FROM data_catalog ORDER BY layer, dataset_name
        """, conn)
        conn.close()
        print("\n" + "=" * 80)
        print("📚 CATALOGUE DE DONNÉES — Marché Automobile Marocain")
        print("=" * 80)
        print(df.to_string(index=False))
        print("=" * 80)
    except Exception as e:
        print(f"⚠️ Erreur affichage catalogue: {e}")


if __name__ == "__main__":
    initialize_governance()
    print_catalog()
