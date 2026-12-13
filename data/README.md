# 📂 Données — Dataset Réel Marché Automobile Marocain

Ce dossier doit contenir le fichier `morocco_cars.csv` **avant le démarrage du projet**.

## Téléchargement du Dataset

### Option 1 : Kaggle CLI (Recommandé)

```bash
pip install kaggle

# Configurez votre token API Kaggle dans ~/.kaggle/kaggle.json
# puis :
kaggle datasets download -d engmhamdi/car-listings-in-morocco
unzip car-listings-in-morocco.zip -d .
# Renommer si nécessaire :
mv *.csv morocco_cars.csv
```

**URL Kaggle :** https://www.kaggle.com/datasets/engmhamdi/car-listings-in-morocco

### Option 2 : Mendeley Data (MUCars 2024)

Téléchargez `cars_dataframe.csv` depuis :
https://data.mendeley.com/datasets/mucars

Puis renommez-le :
```bash
mv cars_dataframe.csv morocco_cars.csv
```

### Option 3 : GitHub (scrapes existants)

Plusieurs repos GitHub contiennent des extraits :
- https://github.com/RIALI-MOUAD/avito-scrap
- https://github.com/AbderrahimAl/Data-Extraction-Avito

## Format attendu

Le fichier CSV doit contenir au minimum ces colonnes (noms flexibles) :

| Colonne | Alias acceptés | Description |
|---|---|---|
| title | titre, Titre | Titre de l'annonce |
| brand | marque, Marque | Marque de la voiture |
| model | modele, Modele | Modèle |
| year | annee, Annee | Année de fabrication |
| price | prix, Prix | Prix en DH |
| mileage | kilometrage, km | Kilométrage |
| fuel | carburant | Type de carburant |
| gearbox | boite, transmission | Boîte de vitesses |
| city | localisation, ville | Ville |

## Volume attendu

- **Minimum :** 10 000 lignes (pour justifier le traitement distribué)
- **Recommandé :** 50 000+ lignes (MUCars 2024 : ~100 000 lignes)

## Conformité RGPD

Le dataset Kaggle Morocco Cars contient uniquement des annonces **publiques** 
issues d'Avito.ma. Pas de données personnelles (email, téléphone, nom).
Seule la **ville** (localisation) est collectée, pas l'adresse exacte.

Base légale RGPD : Intérêt légitime — Article 6.1.f du RGPD.
