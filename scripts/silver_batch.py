
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ==================================================
# 1. VERIFICATION DU CONTROLE QUALITE
# ==================================================

rapport = Path(
    "/home/jovyan/work/docs/quality_report.json"
)

with rapport.open(encoding="utf-8") as fichier:
    quality = json.load(fichier)

if not quality.get("success"):
    raise SystemExit("CONTROLE QUALITE NON VALIDE")

print("CONTROLE GREAT EXPECTATIONS VALIDE")

# ==================================================
# 2. INITIALISATION SPARK ET DELTA LAKE
# ==================================================

spark = (
    SparkSession.builder
    .appName("Supermarket_Silver_Batch")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==================================================
# 3. CHEMINS
# ==================================================

bronze_path = (
    "/home/jovyan/work/lakehouse/bronze/ventes_batch"
)

silver_path = (
    "/home/jovyan/work/lakehouse/silver/ventes_batch"
)

# ==================================================
# 4. LECTURE BRONZE
# ==================================================

df = spark.read.format("delta").load(bronze_path)

nb_avant = df.count()

# ==================================================
# 5. CONVERSION DES TYPES
# ==================================================

df = (
    df
    .withColumn(
        "transaction_id",
        F.expr("try_cast(transaction_id as bigint)")
    )
    .withColumn(
        "date_vente",
        F.expr("try_cast(date_vente as date)")
    )
    .withColumn(
        "quantite",
        F.expr("try_cast(quantite as int)")
    )
    .withColumn(
        "prix_unitaire",
        F.expr("try_cast(prix_unitaire as decimal(10,2))")
    )
    .withColumn(
        "remise",
        F.expr("try_cast(remise as int)")
    )
    .withColumn(
        "montant_total",
        F.expr("try_cast(montant_total as decimal(12,2))")
    )
)

# ==================================================
# 6. NETTOYAGE ET NORMALISATION
# ==================================================

for colonne in [
    "produit_id",
    "produit",
    "categorie",
    "magasin_id",
    "mode_paiement",
    "heure_vente"
]:
    df = df.withColumn(
        colonne,
        F.trim(F.col(colonne))
    )

df = (
    df
    .withColumn("produit_id", F.upper("produit_id"))
    .withColumn("magasin_id", F.upper("magasin_id"))
    .withColumn("mode_paiement", F.initcap("mode_paiement"))
)

# ==================================================
# 7. TRAITEMENT DES VALEURS MANQUANTES
# ==================================================

colonnes_obligatoires = [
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

df = df.dropna(subset=colonnes_obligatoires)

# ==================================================
# 8. FILTRAGE DES DONNEES INVALIDES
# ==================================================

df = df.filter(
    (F.col("quantite") > 0) &
    (F.col("prix_unitaire") > 0) &
    (F.col("remise").between(0, 100)) &
    (F.col("montant_total") >= 0) &
    (F.col("mode_paiement").isin("Carte", "Especes")) &
    (F.col("magasin_id").isin("M001", "M002", "M003")) &
    (F.col("heure_vente").rlike(
        r"^([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]$"
    ))
)

# ==================================================
# 9. CORRECTION DES MONTANTS
# ==================================================

df = df.withColumn(
    "montant_calcule",
    F.expr("""
        CAST(
            ROUND(
                quantite * prix_unitaire *
                CAST(100 - remise AS DECIMAL(5,2))
                / CAST(100 AS DECIMAL(5,2)),
                2
            ) AS DECIMAL(12,2)
        )
    """)
)

df = df.withColumn(
    "ecart_montant",
    F.abs(
        F.col("montant_total") -
        F.col("montant_calcule")
    ).cast("decimal(12,2)")
)

# Conservation des transactions dans la tolerance
df = df.filter(
    F.col("ecart_montant") <=
    F.lit("0.01").cast("decimal(12,2)")
)

nb_corrigees = df.filter(
    F.col("ecart_montant") > 0
).count()

# Harmonisation des montants
df = df.withColumn(
    "montant_total",
    F.col("montant_calcule")
)

df = df.drop(
    "montant_calcule",
    "ecart_montant"
)

# ==================================================
# 10. SUPPRESSION DES DOUBLONS
# ==================================================

df = df.dropDuplicates(["transaction_id"])

# ==================================================
# 11. CREATION DU TIMESTAMP
# ==================================================

df = df.withColumn(
    "timestamp_vente",
    F.to_timestamp(
        F.concat_ws(
            " ",
            F.col("date_vente"),
            F.col("heure_vente")
        ),
        "yyyy-MM-dd HH:mm:ss"
    )
)

df = df.withColumn(
    "date_traitement",
    F.current_timestamp()
)

# ==================================================
# 12. STOCKAGE SILVER
# ==================================================

df.write.format("delta").mode("overwrite").save(
    silver_path
)

# ==================================================
# 13. VERIFICATION FINALE
# ==================================================

silver = spark.read.format("delta").load(silver_path)

nb_apres = silver.count()

nb_distincts = silver.select(
    "transaction_id"
).distinct().count()

print("\n===== COUCHE SILVER BATCH =====")

print("Transactions Bronze :", nb_avant)
print("Transactions Silver :", nb_apres)
print("Lignes eliminees :", nb_avant - nb_apres)
print("Montants corriges :", nb_corrigees)
print("Identifiants distincts :", nb_distincts)
print("Nombre de colonnes :", len(silver.columns))

print("\n===== SCHEMA SILVER =====")
silver.printSchema()

print("\n===== APERCU SILVER =====")
silver.show(5, truncate=False)

assert nb_apres == nb_avant
assert nb_distincts == nb_apres

print("\nCOUCHE SILVER BATCH TERMINEE")

spark.stop()
