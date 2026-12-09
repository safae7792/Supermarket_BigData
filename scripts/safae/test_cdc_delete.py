
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import json

spark = (
    SparkSession.builder
    .appName("Safae_Test_CDC_Delete")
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

BASE = "/home/jovyan/work/lakehouse"

with open(
    "/home/jovyan/work/docs/quality_cdc_report.json",
    encoding="utf-8"
) as f:
    quality = json.load(f)

assert quality["success"]

bronze = (
    spark.read.format("delta")
    .option("versionAsOf", quality["bronze_version"])
    .load(BASE + "/bronze/ventes_streaming")
)

silver = spark.read.format("delta").load(
    BASE + "/silver/ventes_streaming"
)

gold = spark.read.format("delta").load(
    BASE + "/gold/ventes_gold"
)

events = (
    bronze.filter(F.col("value").isNotNull())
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

window = Window.partitionBy(
    "transaction_id"
).orderBy(F.col("offset").desc())

deleted = (
    events.withColumn("rang", F.row_number().over(window))
    .filter((F.col("rang") == 1) & (F.col("operation") == "d"))
    .select("transaction_id")
)

nb_deleted = deleted.count()

nb_silver = silver.join(
    deleted, "transaction_id", "inner"
).count()

nb_gold = gold.join(
    deleted, "transaction_id", "inner"
).count()

print("\n===== TEST SUPPRESSION CDC - SAFAE ASSAL =====")

print("Transactions supprimees dans Bronze :", nb_deleted)

deleted.show()

print("Transactions supprimees presentes dans Silver :", nb_silver)
print("Transactions supprimees presentes dans Gold :", nb_gold)

assert nb_deleted > 0
assert nb_silver == 0
assert nb_gold == 0

print("\nTEST SUPPRESSION CDC REUSSI")

spark.stop()

