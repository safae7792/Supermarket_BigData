
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ==================================================
# 1. VERIFICATION DU CONTROLE QUALITE CDC
# ==================================================

rapport = Path(
    "/home/jovyan/work/docs/quality_cdc_test_report.json"
)

with rapport.open(encoding="utf-8") as fichier:
    quality = json.load(fichier)

if not quality.get("success"):
    raise SystemExit("CONTROLE QUALITE CDC NON VALIDE")

print("CONTROLE QUALITE CDC VALIDE")

# ==================================================
# 2. INITIALISATION SPARK ET DELTA LAKE
# ==================================================

spark = (
    SparkSession.builder
    .appName("Supermarket_Silver_Streaming_Test")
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
    "/home/jovyan/work/lakehouse/bronze/ventes_streaming_test"
)

silver_path = (
    "/home/jovyan/work/lakehouse/silver/ventes_streaming_test"
)

# ==================================================
# 4. LECTURE BRONZE STREAMING
# ==================================================

if "bronze_version" not in quality:
    raise RuntimeError("Version Bronze absente du rapport qualite")

bronze_version = int(quality["bronze_version"])

print("Version Bronze validee :", bronze_version)

df = spark.read.format("delta").option(
    "versionAsOf", bronze_version
).load(bronze_path)

nb_messages = df.count()

nb_tombstones = df.filter(
    F.col("value").isNull()
).count()

# Suppression des tombstones du traitement Silver
events = df.filter(F.col("value").isNotNull())

# Extraction des identifiants et des operations CDC
events = (
    events
    .withColumn(
        "transaction_id",
        F.get_json_object("key", "$.transaction_id")
        .cast("long")
    )
    .withColumn(
        "operation",
        F.get_json_object("value", "$.op")
    )
)

# ==================================================
# 5. DEDUPLICATION ET GESTION CDC
# ==================================================

events = events.dropDuplicates(
    ["topic", "partition", "offset"]
)

if events.filter(
    F.col("transaction_id").isNull() |
    F.col("operation").isNull() |
    ~F.col("operation").isin("r", "c", "u", "d")
).count() > 0:
    raise SystemExit("EVENEMENTS CDC INVALIDES")

# Recuperer la derniere operation de chaque vente
window = Window.partitionBy(
    "transaction_id"
).orderBy(
    F.col("offset").desc()
)

latest = (
    events
    .withColumn("rang", F.row_number().over(window))
    .filter(F.col("rang") == 1)
)

nb_supprimees = latest.filter(
    F.col("operation") == "d"
).count()

# Conserver uniquement les ventes actives
active = latest.filter(
    F.col("operation").isin("r", "c", "u")
)

# ==================================================
# 6. EXTRACTION DES DONNEES
# ==================================================

def champ(nom):
    return F.get_json_object(
        F.col("value"),
        "$.after." + nom
    )

ventes = active.select(
    F.col("transaction_id"),

    champ("date_vente").cast("int")
        .alias("date_jours"),

    champ("heure_vente").cast("long")
        .alias("heure_microsecondes"),

    champ("produit_id").alias("produit_id"),

    champ("produit").alias("produit"),

    champ("categorie").alias("categorie"),

    champ("quantite").cast("int")
        .alias("quantite"),

    champ("prix_unitaire").cast("decimal(10,2)")
        .alias("prix_unitaire"),

    champ("remise").cast("int")
        .alias("remise"),

    champ("magasin_id").alias("magasin_id"),

    champ("mode_paiement").alias("mode_paiement"),

    champ("montant_total").cast("decimal(12,2)")
        .alias("montant_total"),

    F.col("date_ingestion"),
    F.col("source")
)

# ==================================================
# 7. CONVERSION DES DATES ET HEURES DEBEZIUM
# ==================================================

ventes = ventes.withColumn(
    "date_vente",
    F.date_add(
        F.lit("1970-01-01").cast("date"),
        F.col("date_jours")
    )
)

ventes = ventes.withColumn(
    "secondes",
    F.floor(F.col("heure_microsecondes") / 1000000)
)

ventes = ventes.withColumn(
    "heure_vente",
    F.format_string(
        "%02d:%02d:%02d",
        F.floor(F.col("secondes") / 3600).cast("int"),
        F.floor(
            (F.col("secondes") % 3600) / 60
        ).cast("int"),
        (F.col("secondes") % 60).cast("int")
    )
)

# ==================================================
# 8. NETTOYAGE ET NORMALISATION
# ==================================================

for colonne in [
    "produit_id",
    "produit",
    "categorie",
    "magasin_id",
    "mode_paiement"
]:
    ventes = ventes.withColumn(
        colonne,
        F.trim(F.col(colonne))
    )

ventes = (
    ventes
    .withColumn("produit_id", F.upper("produit_id"))
    .withColumn("magasin_id", F.upper("magasin_id"))
    .withColumn("mode_paiement", F.initcap("mode_paiement"))
)

# ==================================================
# 9. CONTROLE ET HARMONISATION DES MONTANTS
# ==================================================

ventes = ventes.withColumn(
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

ventes = ventes.withColumn(
    "ecart_montant",
    F.abs(
        F.col("montant_total") -
        F.col("montant_calcule")
    )
)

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

nb_avant = ventes.count()

ventes = ventes.dropna(
    subset=colonnes_obligatoires
)

ventes = ventes.filter(
    (F.col("quantite") > 0) &
    (F.col("prix_unitaire") > 0) &
    (F.col("remise").between(0, 100)) &
    (F.col("montant_total") >= 0) &
    (F.col("magasin_id").isin("M001", "M002", "M003")) &
    (F.col("mode_paiement").isin("Carte", "Especes")) &
    (F.col("secondes").between(0, 86399)) &
    (
        F.col("ecart_montant") <=
        F.lit("0.01").cast("decimal(12,2)")
    )
)

if ventes.count() != nb_avant:
    raise SystemExit("VENTES CDC INVALIDES DETECTEES")

ventes = ventes.withColumn(
    "montant_total",
    F.col("montant_calcule")
)

# ==================================================
# 10. AJOUT DES METADONNEES
# ==================================================

ventes = ventes.withColumn(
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

ventes = ventes.withColumn(
    "date_traitement",
    F.current_timestamp()
)

# Meme structure que Silver Batch
ventes = ventes.select(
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
    "montant_total",
    "date_ingestion",
    "source",
    "timestamp_vente",
    "date_traitement"
)

# ==================================================
# 11. STOCKAGE DELTA LAKE
# ==================================================

ventes.write.format("delta").mode("overwrite").save(
    silver_path
)

# ==================================================
# 12. VERIFICATION FINALE
# ==================================================

silver = spark.read.format("delta").load(silver_path)

nb_actives = silver.count()

print("\n===== COUCHE SILVER STREAMING =====")

print("Messages Bronze :", nb_messages)
print("Tombstones ignores :", nb_tombstones)
print("Transactions supprimees :", nb_supprimees)
print("Transactions actives :", nb_actives)
print("Nombre de colonnes :", len(silver.columns))

silver.select(
    "transaction_id",
    "date_vente",
    "heure_vente",
    "produit",
    "quantite",
    "montant_total"
).orderBy("transaction_id").show(
    20, truncate=False
)

assert silver.select(
    "transaction_id"
).distinct().count() == nb_actives

print("COUCHE SILVER STREAMING TERMINEE")

spark.stop()


