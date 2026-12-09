
import json
from pathlib import Path

import great_expectations as gx
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ==================================================
# 1. INITIALISATION DE SPARK ET DELTA LAKE
# ==================================================

spark = (
    SparkSession.builder
    .appName("Supermarket_Data_Quality")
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
# 2. LECTURE DE LA COUCHE BRONZE
# ==================================================

path = "/home/jovyan/work/lakehouse/bronze/ventes_batch"

df = spark.read.format("delta").load(path)

# ==================================================
# 3. CONVERSION DES TYPES
# ==================================================

df = (
    df
    .withColumn(
        "transaction_id",
        F.expr("try_cast(transaction_id as bigint)")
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
    .withColumn(
        "date_vente",
        F.expr("try_cast(date_vente as date)")
    )
)

# ==================================================
# 4. CORRECTION DU PROBLEME D'ARRONDI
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

# Tolerance maximale : un centime

df = df.withColumn(
    "montant_coherent",
    F.when(
        F.col("ecart_montant") <=
        F.lit("0.01").cast("decimal(12,2)"),
        1
    ).otherwise(0)
)

print("\n===== DIAGNOSTIC DES MONTANTS =====")

print(
    "Transactions avec ecart :",
    df.filter(F.col("ecart_montant") > 0).count()
)

print(
    "Transactions hors tolerance :",
    df.filter(F.col("montant_coherent") == 0).count()
)

df.agg(
    F.max("ecart_montant").alias("ecart_maximal")
).show()

# ==================================================
# 5. CONFIGURATION GREAT EXPECTATIONS
# ==================================================

context = gx.get_context(mode="ephemeral")

source = context.data_sources.add_spark(
    name="supermarket_spark"
)

asset = source.add_dataframe_asset(
    name="ventes_bronze"
)

batch_definition = (
    asset.add_batch_definition_whole_dataframe(
        "ventes_historiques"
    )
)

suite = context.suites.add(
    gx.ExpectationSuite(
        name="supermarket_quality_suite"
    )
)

gxe = gx.expectations

# ==================================================
# 6. CONTROLE DES VALEURS MANQUANTES
# ==================================================

colonnes_obligatoires = [
    "transaction_id",
    "produit_id",
    "produit",
    "categorie",
    "quantite",
    "prix_unitaire",
    "remise",
    "date_vente",
    "magasin_id",
    "mode_paiement",
    "montant_total"
]

for colonne in colonnes_obligatoires:
    suite.add_expectation(
        gxe.ExpectColumnValuesToNotBeNull(
            column=colonne
        )
    )

# ==================================================
# 7. REGLES DE QUALITE
# ==================================================

# Identifiants uniques
suite.add_expectation(
    gxe.ExpectColumnValuesToBeUnique(
        column="transaction_id"
    )
)

# Quantites positives
suite.add_expectation(
    gxe.ExpectColumnValuesToBeBetween(
        column="quantite",
        min_value=1
    )
)

# Prix positifs
suite.add_expectation(
    gxe.ExpectColumnValuesToBeBetween(
        column="prix_unitaire",
        min_value=0.01
    )
)

# Remises valides
suite.add_expectation(
    gxe.ExpectColumnValuesToBeBetween(
        column="remise",
        min_value=0,
        max_value=100
    )
)

# Modes de paiement autorises
suite.add_expectation(
    gxe.ExpectColumnValuesToBeInSet(
        column="mode_paiement",
        value_set=["Carte", "Especes"]
    )
)

# Coherence des montants
suite.add_expectation(
    gxe.ExpectColumnValuesToBeInSet(
        column="montant_coherent",
        value_set=[1]
    )
)

# Magasins autorises
suite.add_expectation(
    gxe.ExpectColumnValuesToBeInSet(
        column="magasin_id",
        value_set=["M001", "M002", "M003"]
    )
)

# Nombre de transactions
suite.add_expectation(
    gxe.ExpectTableRowCountToEqual(
        value=1000000
    )
)

# ==================================================
# 8. EXECUTION DE LA VALIDATION
# ==================================================

validation = context.validation_definitions.add(
    gx.ValidationDefinition(
        name="validation_ventes_bronze",
        data=batch_definition,
        suite=suite
    )
)

resultat = validation.run(
    batch_parameters={"dataframe": df}
)

# ==================================================
# 9. AFFICHAGE DES RESULTATS
# ==================================================

print("\n===== GREAT EXPECTATIONS =====")

print("Version :", gx.__version__)
print("Transactions controlees :", df.count())
print("Validation globale :", resultat.success)

print("\n===== STATISTIQUES =====")

for cle, valeur in resultat.statistics.items():
    print(cle, ":", valeur)

# Affichage des regles ayant echoue

if not resultat.success:
    print("\n===== REGLES NON VALIDEES =====")

    for regle in resultat.results:
        if not regle.success:
            print(regle.expectation_config)
            print(regle.result)

# ==================================================
# 10. SAUVEGARDE DU RAPPORT JSON
# ==================================================

output = Path(
    "/home/jovyan/work/docs/quality_report.json"
)

output.parent.mkdir(
    parents=True,
    exist_ok=True
)

with open(output, "w", encoding="utf-8") as fichier:
    json.dump(
        resultat.to_json_dict(),
        fichier,
        indent=4,
        default=str
    )

print("\nRapport genere :", output)

success = resultat.success

spark.stop()

# ==================================================
# 11. RESULTAT FINAL
# ==================================================

if success:
    print("\nCONTROLE QUALITE REUSSI")
else:
    print("\nDES ANOMALIES ONT ETE DETECTEES")
    raise SystemExit(1)
