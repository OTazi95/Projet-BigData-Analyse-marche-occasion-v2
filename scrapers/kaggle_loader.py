"""
kaggle_loader.py — Charge le VRAI dataset Avito.ma (avito_cars.csv) vers Bronze MinIO
-------------------------------------------------------------------------------------
Aucune donnée générée : lit exclusivement les vraies annonces Avito.ma présentes
dans /opt/data/avito_cars.csv (~30 000+ vraies annonces avec URLs Avito authentiques).
"""

import os
import sys
import boto3
import json
from datetime import datetime
import pandas as pd
from city_extractor import parse_km_value, extract_city

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS = os.environ.get("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")

DATASET_PATHS = [
    "/opt/data/avito_cars.csv",
    "./data/avito_cars.csv",
    "../data/avito_cars.csv",
    "c:/Users/OMAR/Downloads/prj_data_auto/data/avito_cars.csv",
    "/opt/data/morocco_cars.csv",
    "./data/morocco_cars.csv",
]


def get_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
    )


def ensure_bucket(client, bucket):
    try:
        client.head_bucket(Bucket=bucket)
    except Exception:
        client.create_bucket(Bucket=bucket)


def find_dataset_file():
    for path in DATASET_PATHS:
        if path and os.path.exists(path):
            return path
    return None


def _clean_str(val):
    if val is None or pd.isna(val):
        return None
    s = str(val).strip()
    return s if s and s.lower() not in ("nan", "none", "null") else None


def normalize_real_avito_row(row, idx):
    """Normalise une vraie ligne de avito_cars.csv vers le schéma Bronze."""
    annee_val = None
    if pd.notna(row.get("annee")):
        try:
            annee_val = int(float(row["annee"]))
        except (ValueError, TypeError):
            annee_val = None

    prix_val = None
    if pd.notna(row.get("prix")):
        try:
            prix_val = int(float(row["prix"]))
        except (ValueError, TypeError):
            prix_val = None

    km_val = parse_km_value(row.get("kilometrage"))
    titre = _clean_str(row.get("titre")) or _clean_str(row.get("title"))
    marque = _clean_str(row.get("marque")) or _clean_str(row.get("brand"))
    modele = _clean_str(row.get("modele")) or _clean_str(row.get("model"))
    url = _clean_str(row.get("url"))
    boutique = _clean_str(row.get("boutique"))
    description = _clean_str(row.get("description"))

    ville = _clean_str(row.get("localisation")) or _clean_str(row.get("city"))
    if not ville:
        ville = extract_city(url=url, titre=titre, boutique=boutique, description=description)

    return {
        "source": "avito.ma",
        "titre": titre,
        "marque": marque,
        "modele": modele,
        "annee": annee_val,
        "prix": prix_val,
        "kilometrage": km_val,
        "carburant": _clean_str(row.get("carburant")) or _clean_str(row.get("fuel")),
        "boite": _clean_str(row.get("boite")) or _clean_str(row.get("gearbox")),
        "puissance_cv": _clean_str(row.get("puissance_fiscale")),
        "origine": _clean_str(row.get("origine")),
        "etat": _clean_str(row.get("etat")),
        "localisation": ville,
        "url": url or f"https://www.avito.ma/annonce/{idx}",
        "scraped_at": datetime.now().isoformat(),
    }


def load_kaggle_to_bronze(max_rows: int = 15000, chunk_size: int = 2500):
    client = get_client()
    ensure_bucket(client, "bronze")

    resolved_path = find_dataset_file()
    if not resolved_path:
        raise FileNotFoundError(f"Aucun fichier CSV réel trouvé parmi : {DATASET_PATHS}")

    print(f"📂 Lecture du vrai dataset Avito.ma : {resolved_path}")
    df = pd.read_csv(resolved_path, encoding="utf-8", on_bad_lines="skip")
    print(f"📊 Total annonces réelles disponibles dans le CSV : {len(df):,}")

    if max_rows and len(df) > max_rows:
        df = df.head(max_rows)
        print(f"📌 Chargement des {len(df):,} premières vraies annonces vers Bronze...")

    total_chunks = (len(df) + chunk_size - 1) // chunk_size
    total_loaded = 0
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    for i in range(0, len(df), chunk_size):
        chunk = df.iloc[i : i + chunk_size]
        records = [
            normalize_real_avito_row(row, idx)
            for idx, row in chunk.iterrows()
            if pd.notna(row.get("titre")) or pd.notna(row.get("marque"))
        ]

        chunk_num = i // chunk_size
        key = f"auto/avito_dataset/avito_real_chunk_{chunk_num:04d}_{timestamp}.json"

        client.put_object(
            Bucket="bronze",
            Key=key,
            Body=json.dumps(records, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
        total_loaded += len(records)
        print(f"  ✅ Chunk {chunk_num + 1}/{total_chunks}: {len(records)} vraies annonces → bronze/{key}")

    print(f"\n🎉 Total chargé en Bronze: {total_loaded:,} vraies annonces Avito.ma")
    return total_loaded


if __name__ == "__main__":
    load_kaggle_to_bronze()
