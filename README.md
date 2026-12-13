# 🚗 Plateforme Big Data — Analyse du Marché Automobile Marocain
## Avito.ma × Wandaloo.com — Architecture Lambda Médaillon

---

## 🎯 Problématique

Comment analyser les tendances du marché automobile d'occasion au Maroc à partir des annonces
en ligne (Avito.ma + Wandaloo.com) pour :
- Prédire le **prix de vente** d'une voiture d'occasion (ML)
- Identifier les **marques et modèles les plus populaires** (Analytics)
- Surveiller l'**évolution des prix** par région et par carburant (Dashboard)
- Détecter les **anomalies de prix** en temps réel (Streaming)

## 👥 Équipe

| Rôle | Étudiant | Responsabilité |
|---|---|---|
| Ingestion | Omar Tazi | Scraping Avito/Wandaloo, Kafka, Bronze |
| Lakehouse & Qualité | Meriam Erragragui | Silver Delta Lake, Great Expectations |
| Analytics, ML, Orchestration, Visualisation, Gouvernance | Wissal Lmhal | Gold, MLlib, Airflow, Streamlit (Dashboard & Monitoring) |

---

## 🏗️ Architecture Lambda — Médaillon

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     SOURCES DE DONNÉES RÉELLES                              │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────────────┐  │
│  │  Avito.ma        │  │  Wandaloo.com    │  │  Dataset Kaggle/Mendeley │  │
│  │  (Scraper HTTP)  │  │  (Scraper HTTP)  │  │  morocco_cars.csv        │  │
│  │  ~100k annonces  │  │  ~2k annonces    │  │  ~100k annonces réelles  │  │
│  └────────┬─────────┘  └────────┬─────────┘  └───────────┬──────────────┘  │
└───────────┼─────────────────────┼────────────────────────┼─────────────────┘
            │                     │                        │
  ┌─────────┼────── BATCH PATH ───┼────────────────────────┼──────────────┐
  │         ▼  Airflow DAG        ▼                        ▼              │
  │  ┌──────────────────────────────────────────────────────────────┐    │
  │  │            🥉 BRONZE — MinIO (s3a://bronze/auto/)            │    │
  │  │   avito/  wandaloo/  kaggle/  (JSON brut, horodaté, source)  │    │
  │  └──────────────────────────┬───────────────────────────────────┘    │
  │                             │  Spark ETL (bronze_to_silver.py)       │
  │                             ▼                                         │
  │  ┌──────────────────────────────────────────────────────────────┐    │
  │  │        🥈 SILVER — MinIO Delta Lake (s3a://silver/auto/)      │    │
  │  │   Nettoyage + Dédup + Normalisation + Great Expectations      │    │
  │  └──────────────────────────┬───────────────────────────────────┘    │
  │                             │  Spark SQL (silver_to_gold.py)         │
  │                             ▼                                         │
  │  ┌──────────────────────────────────────────────────────────────┐    │
  │  │            🥇 GOLD — Delta Lake + PostgreSQL                   │    │
  │  │   gold_annonces | gold_prix_par_marque | gold_ml_predictions  │    │
  │  │   CUBE(marque, carburant, annee) — Spark SQL OLAP             │    │
  │  └──────────────────────────┬───────────────────────────────────┘    │
  └────────────────────────────┼──────────────────────────────────────────┘
                               │
  ┌─────────────────── SPEED PATH ────────────────────────────────────────┐
  │   Kafka Producer (producer_real.py — replay dataset réel)             │
  │        │  topic: auto-annonces                                        │
  │        ▼                                                               │
  │   Spark Structured Streaming (streaming_consumer_spark.py)            │
  │        │  micro-batch toutes les 30s                                  │
  │        ▼                                                               │
  │   Bronze/Stream Delta Lake (s3a://bronze/auto/stream/)  ─────────────┘
  └────────────────────────────────────────────────────────────────────────
                               │
  ┌────────────────── CONSOMMATEURS ──────────────────────────────────────┐
  │   Streamlit Dashboard & Monitoring (port 8501)                       │
  │   MLflow Experiments (port 5000)   │  Airflow DAGs (port 8085)        │
  └────────────────────────────────────────────────────────────────────────
```

**Choix Lambda justifié :**
- Gros historique batch (~100k annonces Kaggle) → Batch Path
- Surveillance temps réel des nouvelles annonces → Speed Path
- Les deux chemins convergent vers PostgreSQL Gold (réconciliation par URL unique)

---

## 🛠️ Stack Technologique

| Composant | Technologie | Version |
|---|---|---|
| **Ingestion batch** | Python/BeautifulSoup + Kaggle Dataset | 3.11 |
| **Streaming** | Apache Kafka + Spark Structured Streaming | 7.4.0 / 3.5.3 |
| **Orchestration** | Apache Airflow | 2.x |
| **Data Lake** | MinIO (S3-compatible) | latest |
| **Lakehouse** | Delta Lake | 3.2.0 |
| **Transformations** | Apache Spark | 3.5.3 |
| **Analytics** | Spark SQL (CUBE/OLAP) | 3.5.3 |
| **ML** | Spark MLlib (RandomForest) | 3.5.3 |
| **MLOps** | MLflow | latest |
| **Qualité** | Great Expectations (custom) | — |
| **Data Warehouse** | PostgreSQL | 15 |
| **Dashboard & Monitoring** | Streamlit + Plotly | — |
| **Conteneurisation** | Docker Compose | — |

---

## ⚡ Démarrage Rapide

### Prérequis
- Docker Desktop (8 GB RAM minimum)
- 10 GB espace disque libre
- Ports libres : 8085, 8501, 9000, 9001, 5432, 9092, 5000, 8080, 8081

### 1. Dataset réel (OBLIGATOIRE avant le démarrage)

```bash
# Télécharger le dataset Kaggle Morocco Cars
pip install kaggle
kaggle datasets download -d engmhamdi/car-listings-in-morocco
unzip car-listings-in-morocco.zip -d ./data/
mv ./data/*.csv ./data/morocco_cars.csv
```

> Ou téléchargez directement `cars_dataframe.csv` depuis Mendeley Data (MUCars 2024)
> et placez-le dans `./data/morocco_cars.csv`

### 2. Lancer tous les services

```bash
docker-compose up --build -d
# Attendre 3-5 minutes que tous les services démarrent
docker-compose ps  # Vérifier que tout est "Up"
```

### 3. Initialiser la gouvernance

```bash
docker exec -it postgres_dw psql -U admin -d auto_warehouse -f /docker-entrypoint-initdb.d/init.sql
```

### 4. Ingestion Bronze — Données Réelles

```bash
# Charger le dataset Kaggle en Bronze (batch path)
docker exec scraper python /app/kaggle_loader.py

# Scraping Avito + Wandaloo (tentative réelle)
docker exec scraper python /app/avito_scraper.py
docker exec scraper python /app/wandaloo_scraper.py

# Démarrer le producer Kafka (speed path — replay temps réel)
docker exec -d scraper python /app/producer_real.py
```

### 5. Lancer le Spark Structured Streaming

```bash
docker exec spark-master spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,\
             io.delta:delta-spark_2.12:3.2.0,\
             org.apache.hadoop:hadoop-aws:3.3.4,\
             com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-jobs/streaming_consumer_spark.py &
```

### 6. Pipeline Médaillon via Airflow

```bash
# Ouvrir Airflow : http://localhost:8085 (admin/admin)
# Déclencher manuellement les DAGs :
#   1. batch_scraping_auto     (ingestion)
#   2. medallion_pipeline      (Bronze → Silver → Gold)
#   3. ml_price_prediction     (Entraînement ML + MLflow)
```

---

## 🌐 Interfaces Web

| Interface | URL | Credentials |
|---|---|---|
| **Airflow** (Orchestration) | http://localhost:8085 | admin / admin |
| **MinIO** (Data Lake) | http://localhost:9001 | minioadmin / minioadmin |
| **MLflow** (ML Tracking) | http://localhost:5000 | — |
| **Kafka UI** (Streaming) | http://localhost:8082 | — |
| **Streamlit** (Dashboard & Monitoring) | http://localhost:8501 | — |
| **Spark UI** (Jobs) | http://localhost:8081 | — |

---

## 📊 Couches Médaillon

### 🥉 Bronze — Données Brutes
- **Stockage :** MinIO `s3a://bronze/auto/`
- **Format :** JSON (brut, sans transformation)
- **Sources :** avito.ma, wandaloo.com, kaggle/mendeley, kafka_stream
- **Garantie :** Tolérance maximale, aucune perte

### 🥈 Silver — Données Nettoyées
- **Stockage :** MinIO Delta Lake `s3a://silver/auto/` (partitionné par source)
- **Transformations :** Déduplication, nettoyage prix/km, normalisation marques, typage
- **Qualité :** 10 contrôles Great Expectations (complétude, validité, cohérence, unicité)

### 🥇 Gold — Données Analytiques
- **Stockage :** MinIO Delta Lake `s3a://gold/annonces/` + PostgreSQL
- **Tables :** gold_annonces, gold_prix_par_marque, gold_prix_par_ville, gold_prix_par_annee, gold_annonces_par_source, gold_annonces_par_carburant, gold_ml_predictions
- **Cube OLAP :** `GROUP BY CUBE(marque, carburant, annee)` via Spark SQL

---

## 🤖 Modèle ML — Prédiction de Prix

**Algorithme :** RandomForestRegressor (Spark MLlib)
- 100 arbres, profondeur max 8, seed 42
- Split 80/20 (train/test)

**Feature Engineering :**
- `age = 2026 - annee` (feature temporelle)
- `km_log = log(kilometrage + 1)` (normalisation log)
- StringIndexer : marque, carburant, boite, localisation

**Métriques :** RMSE, MAE, R² — trackées dans MLflow

---

## 🔒 Conformité RGPD

| Donnée | Nature | Mesure |
|---|---|---|
| Annonces | Données publiques | Légal — Art. 6.1.f RGPD |
| Localisation | Niveau ville | Acceptable — pas d'adresse |
| URLs | Publiques | Hachage MD5 pour URLs synthétiques |
| Prix/Km | Non-personnel | Aucune mesure requise |

---

## 🛑 Arrêt

```bash
docker-compose down          # Arrêter
docker-compose down -v       # Arrêter + supprimer volumes
```
