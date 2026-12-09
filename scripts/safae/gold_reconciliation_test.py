
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import json

spark = (
    SparkSession.builder
    .appName("Safae_Gold_Reconciliation_Test")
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
BASE = ROOT + "/lakehouse"

# 1. Verification du rapport qualite CDC

with open(
    ROOT + "/docs/quality_cdc_test_report.json",
    encoding="utf-8"
) as f:
    quality = json.load(f)

assert quality["success"]

bronze_version = int(quality["bronze_version"])

# 2. Lecture des tables

batch = spark.read.format("delta").load(
    BASE + "/silver/ventes_batch"
)

streaming = spark.read.format("delta").load(
    BASE + "/silver/ventes_streaming_test"
)

bronze = (
    spark.read.format("delta")
    .option("versionAsOf", bronze_version)
    .load(BASE + "/bronze/ventes_streaming_test")
)

# 3. Recuperation des operations CDC

events = (
    bronze.filter(F.col("value").isNotNull())
    .dropDuplicates(["topic", "partition", "offset"])
    .withColumn(
        "transaction_id",
        F.get_json_object(
            "key", "$.transaction_id"
        ).cast("long")
    )
    .withColumn(
        "operation",
        F.get_json_object("value", "$.op")
    )
)

assert events.filter(
    F.col("transaction_id").isNull()
    | F.col("operation").isNull()
    | ~F.col("operation").isin("r", "c", "u", "d")
).count() == 0

# Les offsets sont comparables dans une partition.
assert events.select(
    "topic", "partition"
).distinct().count() <= 1

window_cdc = Window.partitionBy(
    "transaction_id"
).orderBy(F.col("offset").desc())

latest = (
    events
    .withColumn(
        "rang", F.row_number().over(window_cdc)
    )
    .filter(F.col("rang") == 1)
)

deleted = latest.filter(
    F.col("operation") == "d"
).select("transaction_id")

active = latest.filter(
    F.col("operation").isin("r", "c", "u")
).select("transaction_id")

# 4. Verification de la coherence Silver / Bronze

silver_ids = streaming.select(
    "transaction_id"
).distinct()

assert silver_ids.join(
    active, "transaction_id", "left_anti"
).count() == 0

assert active.join(
    silver_ids, "transaction_id", "left_anti"
).count() == 0

# 5. Fusion Batch et Streaming

combined = batch.unionByName(streaming)

# Exclusion des transactions supprimees

combined = combined.join(
    deleted,
    "transaction_id",
    "left_anti"
)

# 6. Priorite CDC

combined = combined.withColumn(
    "priorite_source",
    F.when(
        F.col("source") == "KAFKA_CDC", 1
    ).otherwise(0)
)

window = Window.partitionBy(
    "transaction_id"
).orderBy(
    F.col("priorite_source").desc(),
    F.col("date_traitement").desc(),
    F.col("date_ingestion").desc()
)

gold = (
    combined
    .withColumn(
        "rang", F.row_number().over(window)
    )
    .filter(F.col("rang") == 1)
    .drop("rang", "priorite_source")
)

# 7. Enrichissement decisionnel

gold = (
    gold
    .withColumn("annee", F.year("date_vente"))
    .withColumn("mois", F.month("date_vente"))
    .withColumn("trimestre", F.quarter("date_vente"))
    .withColumn("jour", F.dayofmonth("date_vente"))
    .withColumn("heure", F.hour("timestamp_vente"))
    .withColumn("date_gold", F.current_timestamp())
)

# 8. Sauvegarde Delta Lake

gold.write.format("delta").mode("overwrite").save(
    BASE + "/gold/ventes_gold_test"
)

resultat = spark.read.format("delta").load(
    BASE + "/gold/ventes_gold_test"
)

# 9. Tests de reconciliation

nb_gold = resultat.count()

nb_doublons = (
    resultat.groupBy("transaction_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

nb_deleted = resultat.join(
    deleted, "transaction_id", "inner"
).count()

# Test simule : suppression d'une vente Batch

simulation_batch = spark.createDataFrame(
    [(2000001,), (2000002,)],
    ["transaction_id"]
)

simulation_result = simulation_batch.join(
    deleted, "transaction_id", "left_anti"
)

assert simulation_result.count() == 1

assert simulation_result.filter(
    F.col("transaction_id") == 2000001
).count() == 0

assert nb_doublons == 0
assert nb_deleted == 0

# 10. Resultats

print("\n===== RECONCILIATION GOLD FINALE =====")

print("Version Bronze validee :", bronze_version)
print("Transactions Batch :", batch.count())
print("Transactions Streaming :", streaming.count())
print("Transactions Gold :", nb_gold)
print("Suppressions CDC :", deleted.count())
print("Doublons restants :", nb_doublons)
print("Transactions supprimees dans Gold :", nb_deleted)

resultat.agg(
    F.sum("montant_total").alias("CA_total_DH"),
    F.sum("quantite").alias("Quantite_totale")
).show()

print("TEST COHERENCE SILVER CDC : OK")
print("TEST ABSENCE DE DOUBLONS : OK")
print("TEST SUPPRESSION CDC : OK")
print("TEST SUPPRESSION BATCH PAR CDC : OK")

print("\nRECONCILIATION GOLD FINALE REUSSIE")

# Tests supplementaires du scenario CDC

assert batch.count() == 1000000
assert streaming.count() == 1
assert nb_gold == 1000001

assert resultat.filter(
    F.col("transaction_id") == 2000001
).count() == 0

vente_active = resultat.filter(
    F.col("transaction_id") == 2000002
)

assert vente_active.count() == 1

assert vente_active.filter(
    (F.col("montant_total") == 125) &
    (F.col("quantite") == 5) &
    (F.col("produit") == "Fromage") &
    (F.col("source") == "KAFKA_CDC")
).count() == 1

ca_batch = batch.agg(
    F.sum("montant_total")
).first()[0]

ca_gold = resultat.agg(
    F.sum("montant_total")
).first()[0]

assert ca_gold - ca_batch == 125

print("CA Batch :", ca_batch)
print("CA Gold Test :", ca_gold)
print("Augmentation CA :", ca_gold - ca_batch)
print("TEST VENTE ACTIVE : OK")
print("TEST NOMBRE TRANSACTIONS : OK")
print("TEST COHERENCE CHIFFRE AFFAIRES : OK")

spark.stop()


