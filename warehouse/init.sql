-- ═══════════════════════════════════════════════════════════════
-- SCHEMA COMPLET — Plateforme Big Data Automobile Marocain
-- Architecture: Lambda + Médaillon Bronze/Silver/Gold
-- ═══════════════════════════════════════════════════════════════

-- ─── COUCHE GOLD — Annonces enrichies ───────────────────────────
CREATE TABLE IF NOT EXISTS gold_annonces (
    id              SERIAL PRIMARY KEY,
    titre           TEXT,
    marque          VARCHAR(100),
    modele          VARCHAR(100),
    prix            INTEGER,
    kilometrage     INTEGER,
    annee           INTEGER,
    carburant       VARCHAR(50),
    boite_vitesse   VARCHAR(50),
    puissance_fiscale VARCHAR(50),
    origine         VARCHAR(100),
    source          VARCHAR(100),
    url             TEXT UNIQUE,
    localisation    VARCHAR(100),
    langue          VARCHAR(20),
    processed_at    TIMESTAMP
);

-- ─── Prix moyen par marque ───────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold_prix_par_marque (
    id          SERIAL PRIMARY KEY,
    marque      VARCHAR(100),
    prix_moyen  FLOAT,
    prix_min    INTEGER,
    prix_max    INTEGER,
    nb_annonces INTEGER,
    updated_at  TIMESTAMP
);

-- ─── Prix moyen par ville ────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold_prix_par_ville (
    id          SERIAL PRIMARY KEY,
    ville       VARCHAR(100),
    prix_moyen  FLOAT,
    prix_min    INTEGER,
    prix_max    INTEGER,
    nb_annonces INTEGER,
    updated_at  TIMESTAMP
);

-- ─── Prix moyen par année ────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold_prix_par_annee (
    id          SERIAL PRIMARY KEY,
    annee       INTEGER,
    prix_moyen  FLOAT,
    nb_annonces INTEGER,
    updated_at  TIMESTAMP
);

-- ─── Annonces par source ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold_annonces_par_source (
    id          SERIAL PRIMARY KEY,
    source      VARCHAR(100),
    nb_annonces INTEGER,
    updated_at  TIMESTAMP
);

-- ─── Annonces par carburant ──────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold_annonces_par_carburant (
    id          SERIAL PRIMARY KEY,
    carburant   VARCHAR(50),
    nb_annonces INTEGER,
    updated_at  TIMESTAMP
);

-- ─── Prédictions ML ──────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold_ml_predictions (
    id              SERIAL PRIMARY KEY,
    marque          VARCHAR(100),
    modele          VARCHAR(100),
    annee           INTEGER,
    kilometrage     INTEGER,
    carburant       VARCHAR(50),
    boite           VARCHAR(50),
    localisation    VARCHAR(100),
    prix_predit     FLOAT,
    prix_reel       FLOAT,
    model_version   VARCHAR(50),
    rmse            FLOAT,
    r2_score        FLOAT,
    predicted_at    TIMESTAMP DEFAULT NOW()
);

-- ─── Data Lineage ─────────────────────────────────────────────────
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

-- ─── Catalogue de Métadonnées ────────────────────────────────────
CREATE TABLE IF NOT EXISTS metadata_catalog (
    id                  SERIAL PRIMARY KEY,
    table_name          VARCHAR(100) UNIQUE,
    description         TEXT,
    owner               VARCHAR(100),
    layer               VARCHAR(20),
    source_system       VARCHAR(100),
    nb_columns          INTEGER,
    update_frequency    VARCHAR(50),
    sensitivity         VARCHAR(20) DEFAULT 'low',
    rgpd_applicable     BOOLEAN DEFAULT FALSE,
    tags                TEXT[],
    created_at          TIMESTAMP DEFAULT NOW(),
    updated_at          TIMESTAMP DEFAULT NOW()
);

-- ─── Rapports de Qualité — Great Expectations ─────────────────────
CREATE TABLE IF NOT EXISTS data_quality_reports (
    id              SERIAL PRIMARY KEY,
    run_id          VARCHAR(100),
    table_name      VARCHAR(100),
    check_name      VARCHAR(200),
    dimension       VARCHAR(50),
    passed          INTEGER,
    failed          INTEGER,
    rate_percent    FLOAT,
    status          VARCHAR(20),
    executed_at     TIMESTAMP DEFAULT NOW()
);

-- ─── Registre RGPD ───────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS rgpd_registry (
    id                  SERIAL PRIMARY KEY,
    treatment_name      VARCHAR(200),
    purpose             TEXT,
    legal_basis         VARCHAR(100),
    data_categories     TEXT,
    retention_period    VARCHAR(100),
    personal_data       BOOLEAN DEFAULT FALSE,
    anonymized          BOOLEAN DEFAULT TRUE,
    responsible         VARCHAR(100),
    created_at          TIMESTAMP DEFAULT NOW()
);

-- ═══════════════════════════════════════════════════════════════
-- DONNÉES INITIALES — Catalogue et RGPD
-- ═══════════════════════════════════════════════════════════════

-- Catalogue de métadonnées initial
INSERT INTO metadata_catalog (table_name, description, owner, layer, source_system, nb_columns, update_frequency, sensitivity, rgpd_applicable, tags)
VALUES
  ('gold_annonces',
   'Annonces automobiles enrichies et nettoyées — toutes sources confondues (Kaggle, Avito, Wandaloo, Kafka)',
   'Data Team', 'gold', 'bronze_to_silver_pipeline', 15, 'hourly', 'low', false,
   ARRAY['automobile', 'maroc', 'annonces', 'prix']),
  ('gold_prix_par_marque',
   'Agrégat: prix moyen/min/max par marque automobile — cube analytique Spark SQL',
   'Data Team', 'gold', 'silver_to_gold_pipeline', 6, 'hourly', 'low', false,
   ARRAY['agrégat', 'marque', 'prix']),
  ('gold_prix_par_ville',
   'Agrégat: prix moyen par ville marocaine — analyse géographique du marché',
   'Data Team', 'gold', 'silver_to_gold_pipeline', 6, 'hourly', 'low', false,
   ARRAY['agrégat', 'ville', 'géographie']),
  ('gold_prix_par_annee',
   'Agrégat: prix moyen par année de mise en circulation — tendances temporelles',
   'Data Team', 'gold', 'silver_to_gold_pipeline', 4, 'hourly', 'low', false,
   ARRAY['agrégat', 'temporel', 'depreciation']),
  ('gold_annonces_par_source',
   'Répartition des annonces par source de données (Kaggle/Avito/Stream)',
   'Data Team', 'gold', 'silver_to_gold_pipeline', 3, 'hourly', 'low', false,
   ARRAY['agrégat', 'source']),
  ('gold_annonces_par_carburant',
   'Répartition des annonces par type de carburant (Diesel/Essence/Hybride/...)',
   'Data Team', 'gold', 'silver_to_gold_pipeline', 3, 'hourly', 'low', false,
   ARRAY['agrégat', 'carburant']),
  ('gold_ml_predictions',
   'Prédictions ML de prix par RandomForestRegressor Spark MLlib — suivi MLflow',
   'ML Team', 'gold', 'ml_price_prediction_pipeline', 11, 'weekly', 'low', false,
   ARRAY['ml', 'prediction', 'randomforest', 'prix']),
  ('data_lineage',
   'Traçabilité complète du pipeline: source → destination, nb enregistrements, statut',
   'Platform Team', 'meta', 'lineage_logger', 8, 'realtime', 'low', false,
   ARRAY['lineage', 'gouvernance', 'traçabilité']),
  ('metadata_catalog',
   'Catalogue de métadonnées de toutes les tables du Data Warehouse',
   'Platform Team', 'meta', 'catalog_manager', 12, 'manual', 'low', false,
   ARRAY['catalogue', 'métadonnées', 'gouvernance']),
  ('data_quality_reports',
   'Rapports Great Expectations: résultats des contrôles qualité sur Silver',
   'Quality Team', 'meta', 'great_expectations', 9, 'hourly', 'low', false,
   ARRAY['qualité', 'great-expectations', 'validation']),
  ('rgpd_registry',
   'Registre des traitements de données — conformité RGPD (Article 30)',
   'DPO', 'meta', 'rgpd_manager', 10, 'manual', 'low', false,
   ARRAY['rgpd', 'conformité', 'gouvernance'])
ON CONFLICT (table_name) DO NOTHING;

-- Registre RGPD initial
INSERT INTO rgpd_registry (treatment_name, purpose, legal_basis, data_categories, retention_period, personal_data, anonymized, responsible)
VALUES
  ('Collecte annonces automobiles via Kaggle',
   'Analyse du marché automobile marocain — identification des tendances de prix et de volumes',
   'Intérêt légitime (RGPD Art. 6.1.f)',
   'Données publiques non personnelles: prix véhicules, marque, modèle, kilométrage, type carburant, ville (générique)',
   '12 mois — puis suppression ou archivage anonymisé',
   false, true, 'Omar Tazi'),
  ('Pipeline Bronze → Silver → Gold (ETL)',
   'Transformation, nettoyage et agrégation des données automobile pour analyse',
   'Intérêt légitime (RGPD Art. 6.1.f)',
   'Données publiques anonymisées — aucune DCP',
   '12 mois',
   false, true, 'Meriam Erragragui'),
  ('Modèle ML — Prédiction du prix de vente',
   'Entraînement RandomForest Spark MLlib pour prédire le prix des véhicules',
   'Intérêt légitime (RGPD Art. 6.1.f)',
   'Caractéristiques techniques des véhicules (non personnelles): marque, km, année, carburant',
   '24 mois — durée de vie du modèle',
   false, true, 'Wissal Lmhal'),
  ('Streaming Kafka — Annonces temps réel',
   'Ingestion en temps réel des annonces automobiles simulées depuis le dataset Kaggle',
   'Intérêt légitime (RGPD Art. 6.1.f)',
   'Données publiques: attributs véhicule, prix, ville générique — pas de vendeur identifiable',
   '7 jours (rétention Kafka) + 12 mois (Bronze MinIO)',
   false, true, 'Omar Tazi')
ON CONFLICT DO NOTHING;

-- ═══════════════════════════════════════════════════════════════
-- INDEX — Performance
-- ═══════════════════════════════════════════════════════════════
CREATE INDEX IF NOT EXISTS idx_annonces_marque     ON gold_annonces(marque);
CREATE INDEX IF NOT EXISTS idx_annonces_source     ON gold_annonces(source);
CREATE INDEX IF NOT EXISTS idx_annonces_annee      ON gold_annonces(annee);
CREATE INDEX IF NOT EXISTS idx_annonces_ville      ON gold_annonces(localisation);
CREATE INDEX IF NOT EXISTS idx_annonces_prix       ON gold_annonces(prix);
CREATE INDEX IF NOT EXISTS idx_annonces_carburant  ON gold_annonces(carburant);
CREATE INDEX IF NOT EXISTS idx_lineage_pipeline    ON data_lineage(pipeline);
CREATE INDEX IF NOT EXISTS idx_lineage_executed    ON data_lineage(executed_at);
CREATE INDEX IF NOT EXISTS idx_quality_run         ON data_quality_reports(run_id);
CREATE INDEX IF NOT EXISTS idx_quality_executed    ON data_quality_reports(executed_at);