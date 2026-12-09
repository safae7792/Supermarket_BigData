
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, get_json_object, coalesce, lit

spark = (
    SparkSession.builder
    .appName("Verification_Bronze")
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

base = "/home/jovyan/work/lakehouse/bronze"

batch = spark.read.format("delta").load(
    base + "/ventes_batch"
)

streaming = spark.read.format("delta").load(
    base + "/ventes_streaming"
)

nb_batch = batch.count()
nb_streaming = streaming.count()

print("\n===== VALIDATION BRONZE =====")
print("Transactions Batch :", nb_batch)
print("Colonnes Batch :", len(batch.columns))
print("Messages Streaming :", nb_streaming)
print("Colonnes Streaming :", len(streaming.columns))

print("\n===== OPERATIONS CDC =====")

streaming.select(
    coalesce(
        get_json_object(col("value"), "$.op"),
        lit("tombstone")
    ).alias("operation")
).groupBy("operation").count().show()

assert nb_batch == 1000000
assert len(batch.columns) == 14
assert nb_streaming == 9
assert len(streaming.columns) == 8

print("COUCHE BRONZE VALIDEE AVEC SUCCES")

spark.stop()
