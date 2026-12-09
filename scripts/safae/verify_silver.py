
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Safae_Verification_Silver")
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

BASE = "/home/jovyan/work/lakehouse/silver"

batch = spark.read.format("delta").load(
    BASE + "/ventes_batch"
)

streaming = spark.read.format("delta").load(
    BASE + "/ventes_streaming"
)

print("\n===== VERIFICATION SILVER - SAFAE ASSAL =====")

print("Spark :", spark.version)
print("Transactions Batch :", batch.count())
print("Transactions Streaming :", streaming.count())
print("Colonnes Batch :", len(batch.columns))
print("Colonnes Streaming :", len(streaming.columns))

print("\n===== SCHEMA DES DONNEES =====")

batch.printSchema()

print("\n===== APERCU BATCH =====")

batch.show(5, truncate=False)

print("\n===== APERCU STREAMING =====")

streaming.show(7, truncate=False)

print("\nLECTURE SILVER REUSSIE")

spark.stop()

