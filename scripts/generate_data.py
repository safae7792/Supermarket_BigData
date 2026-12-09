
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

# Configuration
N = 1000000
BASE_DIR = Path(__file__).resolve().parent.parent
OUTPUT = BASE_DIR / "data" / "ventes_historiques.csv"

# Catalogue des produits
produits = [
    ("P001", "Lait", "Produits laitiers", 8.50),
    ("P002", "Yaourt", "Produits laitiers", 3.50),
    ("P003", "Pain", "Boulangerie", 2.00),
    ("P004", "Riz", "Epicerie", 18.00),
    ("P005", "Pates", "Epicerie", 12.00),
    ("P006", "Huile", "Epicerie", 22.00),
    ("P007", "Pomme", "Fruits et legumes", 15.00),
    ("P008", "Banane", "Fruits et legumes", 13.00),
    ("P009", "Jus", "Boissons", 10.00),
    ("P010", "Eau", "Boissons", 5.00),
    ("P011", "Poulet", "Viandes", 45.00),
    ("P012", "Fromage", "Produits laitiers", 25.00),
    ("P013", "Savon", "Hygiene", 9.00),
    ("P014", "Shampooing", "Hygiene", 35.00),
    ("P015", "Biscuits", "Epicerie", 7.00)
]

magasins = ["M001", "M002", "M003"]
paiements = ["Especes", "Carte"]

date_debut = datetime(2025, 1, 1)

colonnes = [
    "transaction_id",
    "date_vente",
    "heure_vente",
    "produit_id",
    "produit",
    "categorie",
    "quantite",
    "prix_unitaire",
    "remise",
    "magasin_id",
    "mode_paiement",
    "montant_total"
]

OUTPUT.parent.mkdir(parents=True, exist_ok=True)

with open(OUTPUT, "w", newline="", encoding="utf-8") as fichier:

    writer = csv.writer(fichier)
    writer.writerow(colonnes)

    for i in range(1, N + 1):

        date = date_debut + timedelta(
            days=random.randint(0, 364)
        )

        produit = random.choice(produits)

        heure = f"{random.randint(8, 21):02d}:{random.randint(0, 59):02d}:00"

        if date.weekday() >= 5:
            quantite = random.randint(1, 8)
        else:
            quantite = random.randint(1, 5)

        prix = produit[3]

        remise = random.choices(
            [0, 5, 10, 15, 20],
            weights=[70, 10, 10, 5, 5]
        )[0]

        montant = round(
            quantite * prix * (1 - remise / 100), 2
        )

        writer.writerow([
            i,
            date.strftime("%Y-%m-%d"),
            heure,
            produit[0],
            produit[1],
            produit[2],
            quantite,
            prix,
            remise,
            random.choice(magasins),
            random.choice(paiements),
            montant
        ])

print("Generation terminee avec succes !")
print(f"Nombre de transactions : {N}")
print(f"Nombre de produits : {len(produits)}")
print(f"Nombre de magasins : {len(magasins)}")
print(f"Fichier genere : {OUTPUT}")
