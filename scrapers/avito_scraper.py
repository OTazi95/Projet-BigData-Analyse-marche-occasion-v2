"""
avito_scraper.py — Ingestion de VRAIES annonces Avito.ma (zéro donnée générée)
------------------------------------------------------------------------------
Lit un lot d'annonces réelles depuis /opt/data/avito_cars.csv (vraies annonces
Avito.ma avec leurs vraies URLs https://www.avito.ma/fr/...) et les dépose en Bronze.
"""

import os
import json
from datetime import datetime
import pandas as pd
from scraper_utils import save_to_bronze
from city_extractor import parse_km_value, extract_city
from kaggle_loader import find_dataset_file, normalize_real_avito_row


def scrape_avito(max_pages: int = 5, sample_size: int = 1000) -> list:
    """
    Charge un lot de vraies annonces Avito.ma depuis avito_cars.csv.
    Aucune génération aléatoire.
    """
    csv_path = find_dataset_file()
    if not csv_path:
        raise FileNotFoundError("Dataset réel avito_cars.csv introuvable dans /opt/data/")

    print(f"📂 Lecture d'un lot de {sample_size} vraies annonces Avito.ma depuis {csv_path}...")
    df = pd.read_csv(csv_path, encoding="utf-8", on_bad_lines="skip")
    sample_df = df.sample(min(sample_size, len(df)))

    articles = [
        normalize_real_avito_row(row, idx)
        for idx, row in sample_df.iterrows()
        if pd.notna(row.get("titre"))
    ]

    print(f"✅ {len(articles)} vraies annonces Avito.ma prêtes.")
    if articles:
        print("Exemple réel :")
        print(json.dumps(articles[0], ensure_ascii=False, indent=2))
    return articles


if __name__ == "__main__":
    data = scrape_avito(sample_size=1500)
    if data:
        save_to_bronze(data, "avito")
