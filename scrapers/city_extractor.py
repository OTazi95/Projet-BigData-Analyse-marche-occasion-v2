"""
city_extractor.py — Extraction de la vraie ville marocaine depuis l'URL, le titre ou la boutique Avito.ma
"""

import re

# Mapping des quartiers / secteurs d'URL Avito.ma -> Ville réelle au Maroc
SECTOR_TO_CITY = {
    # Casablanca
    "casablanca": "Casablanca", "anfa": "Casablanca", "maarif": "Casablanca",
    "maârif": "Casablanca", "ain_sebaa": "Casablanca", "ain_chock": "Casablanca",
    "sidi_maarouf": "Casablanca", "lissasfa": "Casablanca", "bourgogne": "Casablanca",
    "californie": "Casablanca", "oasis": "Casablanca", "hay_hassani": "Casablanca",
    "oulfa": "Casablanca", "sidi_bernoussi": "Casablanca", "bernoussi": "Casablanca",
    "belvedere": "Casablanca", "gauthier": "Casablanca", "racine": "Casablanca",
    "2_mars": "Casablanca", "bouskoura": "Casablanca", "dar_bouazza": "Casablanca",
    "cil": "Casablanca", "beausejour": "Casablanca", "palmier": "Casablanca",
    "sbata": "Casablanca", "sidi_moumen": "Casablanca", "roches_noires": "Casablanca",
    "derb_ghallef": "Casablanca", "habous": "Casablanca", "mers_sultan": "Casablanca",
    # Rabat / Salé / Témara
    "rabat": "Rabat", "agdal": "Rabat", "hay_riad": "Rabat", "souissi": "Rabat",
    "hassan": "Rabat", "ocean": "Rabat", "yacoub_el_mansour": "Rabat",
    "aviation": "Rabat", "orangers": "Rabat",
    "salé": "Salé", "sale": "Salé", "bettana": "Salé", "tabriquet": "Salé", "sala_al_jadida": "Salé",
    "témara": "Témara", "temara": "Témara", "harhoura": "Témara", "skhirat": "Témara",
    # Marrakech
    "marrakech": "Marrakech", "gueliz": "Marrakech", "guéliz": "Marrakech",
    "hivernage": "Marrakech", "daoudiate": "Marrakech", "targa": "Marrakech",
    "menara": "Marrakech", "ménara": "Marrakech", "sidi_ghanem": "Marrakech",
    "amerchich": "Marrakech", "massira": "Marrakech", "semalia": "Marrakech", "semlalia": "Marrakech",
    # Tanger
    "tanger": "Tanger", "malabata": "Tanger", "drissia": "Tanger",
    "iberia": "Tanger", "boukhalef": "Tanger", "castilla": "Tanger",
    "val_fleuri": "Tanger", "beni_makada": "Tanger", "charf": "Tanger", "mozart": "Tanger",
    # Fès
    "fès": "Fès", "fes": "Fès", "narjiss": "Fès", "route_immouzer": "Fès",
    "bensouda": "Fès", "saiss": "Fès", "zouagha": "Fès",
    # Agadir
    "agadir": "Agadir", "talborjt": "Agadir", "dakhla": "Agadir",
    "hay_mohammadi": "Agadir", "sonaba": "Agadir", "charaf": "Agadir",
    "inezgane": "Agadir", "ait_melloul": "Agadir",
    # Autres grandes villes
    "meknès": "Meknès", "meknes": "Meknès", "hamria": "Meknès",
    "oujda": "Oujda",
    "kenitra": "Kénitra", "kénitra": "Kénitra", "mimosa": "Kénitra",
    "tétouan": "Tétouan", "tetouan": "Tétouan", "martil": "Tétouan",
    "el_jadida": "El Jadida", "el jadida": "El Jadida",
    "safi": "Safi",
    "mohammedia": "Mohammedia",
    "khouribga": "Khouribga",
    "beni_mellal": "Béni Mellal", "béni mellal": "Béni Mellal", "beni mellal": "Béni Mellal",
    "nador": "Nador",
    "settat": "Settat",
    "berrechid": "Berrechid",
    "larache": "Larache",
    "khemisset": "Khémisset", "khémisset": "Khémisset",
    "taza": "Taza",
    "errachidia": "Errachidia",
    "laayoune": "Laâyoune", "laâyoune": "Laâyoune",
    "essaouira": "Essaouira",
    "ouarzazate": "Ouarzazate",
    "berkane": "Berkane",
}

DIRECT_CITIES = [
    ("Casablanca", r"\b(casablanca|casa)\b"),
    ("Rabat", r"\brabat\b"),
    ("Marrakech", r"\bmarrakech\b"),
    ("Tanger", r"\btanger\b"),
    ("Fès", r"\b(f[èe]s)\b"),
    ("Agadir", r"\bagadir\b"),
    ("Meknès", r"\b(mekn[èe]s)\b"),
    ("Oujda", r"\boujda\b"),
    ("Kénitra", r"\b(k[ée]nitra)\b"),
    ("Tétouan", r"\b(t[ée]touan)\b"),
    ("Salé", r"\bsal[ée]\b"),
    ("Témara", r"\bt[ée]mara\b"),
    ("Mohammedia", r"\bmohamm[ée]dia\b"),
    ("El Jadida", r"\bel\s*jadida\b"),
    ("Safi", r"\bsafi\b"),
    ("Khouribga", r"\bkhouribga\b"),
    ("Béni Mellal", r"\bb[ée]ni\s*mellal\b"),
    ("Nador", r"\bnador\b"),
    ("Settat", r"\bsettat\b"),
    ("Berrechid", r"\bberrechid\b"),
    ("Taza", r"\btaza\b"),
    ("Berkane", r"\bberkane\b"),
    ("Larache", r"\blarache\b"),
]


def parse_km_value(raw_km) -> int | None:
    """
    Convertit une tranche réelle d'Avito ex: '20 000 - 24 999' -> 22499
    ou une valeur numérique '120.000 km' -> 120000.
    """
    if raw_km is None:
        return None
    s = str(raw_km).strip()
    if not s or s.lower() in ("nan", "none", "null"):
        return None
    if "-" in s:
        parts = s.split("-")
        nums = []
        for p in parts:
            d = re.sub(r"[^\d]", "", p)
            if d:
                nums.append(int(d))
        if len(nums) >= 2:
            return (nums[0] + nums[1]) // 2
        if len(nums) == 1:
            return nums[0]
    try:
        return int(float(s.replace(" ", "").replace("\u202f", "")))
    except ValueError:
        d = re.sub(r"[^\d]", "", s)
        return int(d) if d else None


def extract_city(url: str = "", titre: str = "", boutique: str = "", description: str = "") -> str:
    """Extrait la ville réelle depuis le titre, la boutique, le secteur de l'URL Avito ou la description."""
    # 1. Recherche explicite dans titre et boutique (très fiable sur Avito.ma)
    combined_short = f"{titre or ''} {boutique or ''}".lower()
    for city_name, pattern in DIRECT_CITIES:
        if re.search(pattern, combined_short):
            return city_name

    # 2. Extraction du secteur dans l'URL Avito: https://www.avito.ma/fr/<secteur>/voitures_d'occasion/...
    if url:
        m = re.search(r"avito\.ma/fr/([^/]+)/", str(url).lower())
        if m:
            sector = m.group(1).strip()
            if sector in SECTOR_TO_CITY:
                return SECTOR_TO_CITY[sector]

    # 3. Recherche dans la description
    if description:
        desc_lower = str(description).lower()
        for city_name, pattern in DIRECT_CITIES:
            if re.search(pattern, desc_lower):
                return city_name

    return "Maroc (Autre)"
