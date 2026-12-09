
import json
from pathlib import Path
import great_expectations as gx
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Supermarket_CDC_Quality_Test")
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

# Lecture Bronze Streaming
from deltalake import DeltaTable

bronze_version = DeltaTable(
    "/home/jovyan/work/lakehouse/bronze/ventes_streaming_test"
).version()

print("Version Bronze controlee :", bronze_version)

df = spark.read.format("delta").option(
    "versionAsOf", bronze_version
).load(
    "/home/jovyan/work/lakehouse/bronze/ventes_streaming_test"
)

# Extraction des informations CDC
events = df.select(
    F.get_json_object("key", "$.transaction_id")
        .cast("long").alias("transaction_id"),

    F.get_json_object("value", "$.op")
        .alias("operation"),

    F.get_json_object("value", "$.after.produit")
        .alias("produit"),

    F.get_json_object("value", "$.after.quantite")
        .cast("int").alias("quantite"),

    F.get_json_object("value", "$.after.prix_unitaire")
        .cast("decimal(10,2)").alias("prix_unitaire"),

    F.get_json_object("value", "$.after.remise")
        .cast("int").alias("remise"),

    F.get_json_object("value", "$.after.montant_total")
        .cast("decimal(12,2)").alias("montant_total"),

    F.col("partition"),
    F.col("offset")
)

# Comptage des operations
print("\n===== EVENEMENTS CDC =====")

events.groupBy(
    F.coalesce(
        F.col("operation"),
        F.lit("tombstone")
    ).alias("operation")
).count().show()

# Seules les operations contenant une vente
# sont soumises aux controles metier
ventes = events.filter(
    F.col("operation").isin("r", "c", "u")
)

# Verification de la coherence du montant
ventes = ventes.withColumn(
    "montant_coherent",
    F.when(
        F.abs(
            F.col("montant_total") -
            F.round(
                F.col("quantite") *
                F.col("prix_unitaire") *
                (1 - F.col("remise") / 100), 2
            )
        ) < 0.005,
        1
    ).otherwise(0)
)

# Configuration Great Expectations
context = gx.get_context(mode="ephemeral")

source = context.data_sources.add_spark(
    name="cdc_spark"
)

asset = source.add_dataframe_asset(
    name="ventes_cdc"
)

batch = asset.add_batch_definition_whole_dataframe(
    "cdc_batch"
)

suite = context.suites.add(
    gx.ExpectationSuite(name="cdc_quality_suite")
)

gxe = gx.expectations

# Valeurs obligatoires
for colonne in [
    "transaction_id",
    "produit",
    "quantite",
    "prix_unitaire",
    "remise",
    "montant_total"
]:
    suite.add_expectation(
        gxe.ExpectColumnValuesToNotBeNull(
            column=colonne
        )
    )

# Quantite positive
suite.add_expectation(
    gxe.ExpectColumnValuesToBeBetween(
        column="quantite",
        min_value=1
    )
)

# Prix positif
suite.add_expectation(
    gxe.ExpectColumnValuesToBeBetween(
        column="prix_unitaire",
        min_value=0.01
    )
)

# Remise valide
suite.add_expectation(
    gxe.ExpectColumnValuesToBeBetween(
        column="remise",
        min_value=0,
        max_value=100
    )
)

# Montant coherent
suite.add_expectation(
    gxe.ExpectColumnValuesToBeInSet(
        column="montant_coherent",
        value_set=[1]
    )
)

# Operations autorisees
suite.add_expectation(
    gxe.ExpectColumnValuesToBeInSet(
        column="operation",
        value_set=["r", "c", "u"]
    )
)

# Execution de la validation
validation = context.validation_definitions.add(
    gx.ValidationDefinition(
        name="validation_cdc",
        data=batch,
        suite=suite
    )
)

resultat = validation.run(
    batch_parameters={"dataframe": ventes}
)

print("\n===== QUALITE CDC =====")
print("Messages CDC :", df.count())
print("Evenements ventes controles :", ventes.count())
print("Validation globale :", resultat.success)

for cle, valeur in resultat.statistics.items():
    print(cle, ":", valeur)

# Sauvegarde du rapport
output = Path(
    "/home/jovyan/work/docs/quality_cdc_test_report.json"
)

with open(output, "w", encoding="utf-8") as fichier:
    json.dump(
        {**resultat.to_json_dict(), "bronze_version": bronze_version},
        fichier,
        indent=4,
        default=str
    )

print("Rapport genere :", output)

success = resultat.success

spark.stop()

if success:
    print("CONTROLE QUALITE CDC REUSSI")
else:
    print("ANOMALIES CDC DETECTEES")
    raise SystemExit(1)


