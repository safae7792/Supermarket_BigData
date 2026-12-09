
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pathlib import Path

spark = (
    SparkSession.builder
    .appName("Safae_Export_Dashboard_Test")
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

ROOT = "/home/jovyan/work"
BASE = ROOT + "/lakehouse/gold"

OUTPUT = Path(ROOT + "/dashboard_test/data")
OUTPUT.mkdir(parents=True, exist_ok=True)

# 1. Tables necessaires au dashboard
tables = [
    "kpi_global",
    "ca_mensuel",
    "performance_produits",
    "performance_magasins",
    "performance_categories",
    "analyse_paiements",
    "analyse_heures",
    "cube_ventes",
    "ml_model_comparison",
    "ml_predictions_test",
    "predictions_ventes",
    "recommandations_stocks"
]

print("\n===== EXPORT DASHBOARD - SAFAE ASSAL =====")

# 2. Export des tables Gold
for name in tables:

    df = spark.read.format("delta").load(
        BASE + ("/analytics_test/" if name not in ["ml_model_comparison", "ml_predictions_test", "predictions_ventes", "recommandations_stocks"] else "/") + name
    )

    pdf = df.toPandas()

    path = OUTPUT / (name + ".csv")

    pdf.to_csv(
        path,
        index=False,
        encoding="utf-8"
    )

    print(
        "Export :", name,
        "| Lignes :", len(pdf),
        "| OK"
    )

# 3. Donnees detaillees pour les filtres
gold = spark.read.format("delta").load(
    BASE + "/ventes_gold_test"
)

ventes = gold.groupBy(
    "date_vente",
    "produit_id",
    "produit",
    "categorie",
    "magasin_id",
    "mode_paiement",
    "source"
).agg(
    F.sum("montant_total").alias("chiffre_affaires"),
    F.sum("quantite").alias("quantite_vendue"),
    F.count("*").alias("nombre_transactions")
)

ventes.toPandas().to_csv(
    OUTPUT / "ventes_dashboard.csv",
    index=False,
    encoding="utf-8"
)

print("\nExport ventes_dashboard : OK")

# 4. Verification des fichiers
expected = tables + ["ventes_dashboard"]

for name in expected:

    path = OUTPUT / (name + ".csv")

    assert path.exists()
    assert path.stat().st_size > 0

print("\n===== RESUME EXPORT =====")

print("Fichiers CSV exportes :", len(expected))

print("TEST EXISTENCE DES FICHIERS : OK")
print("TEST FICHIERS NON VIDES : OK")

print("\nEXPORT DASHBOARD TERMINE AVEC SUCCES")

spark.stop()

