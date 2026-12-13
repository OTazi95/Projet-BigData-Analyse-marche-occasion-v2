"""
wandaloo_scraper.py — Scraper 100% RÉEL de Wandaloo.com (Occasion Maroc)
-------------------------------------------------------------------------
Extrait en direct les vraies annonces automobiles publiées sur Wandaloo.com
sans aucune donnée générée ou simulée.
"""

import re
import json
import time
import random
import requests
from bs4 import BeautifulSoup
from datetime import datetime
from scraper_utils import save_to_bronze

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
]

# URL officielle de listing paginé des annonces d'occasion Wandaloo.com
WANDALOO_SEARCH_URL = (
    "https://www.wandaloo.com/occasion/"
    "?marque=0&modele=0&budget=0&categorie=0&moteur=0"
    "&transmission=0&vendeur=0&abonne=0&equipement=-&mo=za&pg={page}"
)


def scrape_wandaloo(max_pages: int = 10) -> list:
    """
    Scrape les vraies annonces d'occasion en direct sur Wandaloo.com.
    Aucune donnée simulée : uniquement les vraies annonces en ligne.
    """
    print("\n" + "=" * 60)
    print("🚗 SCRAPING EN DIRECT — WANDALOO.COM (100% VRAIES ANNONCES)")
    print("=" * 60)

    articles = []
    seen_urls = set()

    for page in range(1, max_pages + 1):
        url = WANDALOO_SEARCH_URL.format(page=page)
        headers = {
            "User-Agent": random.choice(USER_AGENTS),
            "Accept-Language": "fr-FR,fr;q=0.9",
            "Referer": "https://www.wandaloo.com/occasion/",
        }

        print(f"  [Wandaloo] Page {page}/{max_pages}...")
        try:
            resp = requests.get(url, headers=headers, timeout=15)
            if resp.status_code != 200:
                print(f"  → HTTP {resp.status_code}, arrêt pagination.")
                break

            soup = BeautifulSoup(resp.text, "html.parser")
            cards = soup.select("ul.items > li.odd, ul.items > li.even")

            if not cards:
                print(f"  → Plus de cartes sur la page {page}.")
                break

            page_count = 0
            for card in cards:
                title_a = card.select_one("p.titre a")
                if not title_a:
                    continue

                titre = title_a.get_text(strip=True)
                ad_url = title_a.get("href", "").strip()
                if not ad_url or ad_url in seen_urls:
                    continue
                seen_urls.add(ad_url)

                prix_span = card.select_one("p.prix span")
                prix_raw = prix_span.get_text(strip=True) if prix_span else None
                prix_digits = re.sub(r"[^\d]", "", prix_raw or "")
                prix_num = int(prix_digits) if prix_digits else None

                # Détails : [Carburant, Année, Puissance fiscale, Kilométrage]
                details = [li.get_text(strip=True) for li in card.select("ul.detail li")]
                carburant = None
                annee = None
                puissance = None
                km_num = None

                for d in details:
                    dl = d.lower()
                    if any(f in dl for f in ["diesel", "essence", "hybride", "electrique", "électrique", "gpl"]):
                        carburant = d
                    elif re.fullmatch(r"(19|20)\d{2}", d):
                        annee = int(d)
                    elif "cv" in dl:
                        puissance = d
                    elif "km" in dl:
                        km_digits = re.sub(r"[^\d]", "", d)
                        km_num = int(km_digits) if km_digits else None

                city_el = card.select_one("p.infos span.city")
                ville = city_el.get_text(strip=True) if city_el else None

                date_el = card.select_one("p.infos span.dateHeure")
                date_pub = date_el.get_text(strip=True) if date_el else datetime.now().isoformat()

                parts = titre.split(maxsplit=1)
                marque = parts[0].title() if parts else None
                modele = parts[1] if len(parts) > 1 else None

                articles.append({
                    "source": "wandaloo.com",
                    "titre": titre,
                    "marque": marque,
                    "modele": modele,
                    "annee": annee,
                    "prix": f"{prix_raw} DH" if prix_raw else None,
                    "prix_numerique": prix_num,
                    "kilometrage": km_num,
                    "carburant": carburant,
                    "puissance_cv": puissance,
                    "localisation": ville,
                    "url": ad_url,
                    "date_publication": date_pub,
                    "scraped_at": datetime.now().isoformat(),
                })
                page_count += 1

            print(f"  → {page_count} vraies annonces extraites (total cumulé: {len(articles)})")
            time.sleep(random.uniform(0.5, 1.2))

        except Exception as e:
            print(f"  → Erreur page {page}: {e}")
            break

    print(f"\n✅ Total Wandaloo réel collecté: {len(articles)} annonces")
    if articles:
        print("Exemple réel extrait:")
        print(json.dumps(articles[0], ensure_ascii=False, indent=2))

    return articles


if __name__ == "__main__":
    data = scrape_wandaloo(max_pages=12)
    if data:
        save_to_bronze(data, "wandaloo")
