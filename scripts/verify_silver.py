
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Supermarket_Verification_Silver")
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

base = "/home/jovyan/work/lakehouse/silver"

# Lecture des deux tables Silver
batch = spark.read.format("delta").load(
    base + "/ventes_batch"
)

streaming = spark.read.format("delta").load(
    base + "/ventes_streaming"
)

nb_batch = batch.count()
nb_streaming = streaming.count()

# Verification des doublons
doublons_batch = nb_batch - batch.select(
    "transaction_id"
).distinct().count()

doublons_streaming = nb_streaming - streaming.select(
    "transaction_id"
).distinct().count()

# Verification de la transaction supprimee
transaction_supprimee = streaming.filter(
    F.col("transaction_id") == 1000006
).count()

# Verification de la compatibilite des schemas
schema_batch = {
    f.name: f.dataType
    for f in batch.schema.fields
}

schema_streaming = {
    f.name: f.dataType
    for f in streaming.schema.fields
}

schemas_compatibles = schema_batch == schema_streaming

# Verification des identifiants communs
ids_communs = batch.select("transaction_id").join(
    streaming.select("transaction_id"),
    "transaction_id",
    "inner"
).count()

print("\n===== VALIDATION SILVER =====")

print("Transactions Batch :", nb_batch)
print("Transactions Streaming :", nb_streaming)
print("Doublons Batch :", doublons_batch)
print("Doublons Streaming :", doublons_streaming)
print("Transaction supprimee encore presente :", transaction_supprimee)
print("Schemas compatibles :", schemas_compatibles)
print("Identifiants communs :", ids_communs)

print("\n===== VENTES STREAMING ACTIVES =====")

streaming.select(
    "transaction_id",
    "produit",
    "quantite",
    "montant_total"
).orderBy("transaction_id").show()

# Tests de validation
assert nb_batch == 1000000
assert nb_streaming == 5
assert doublons_batch == 0
assert doublons_streaming == 0
assert transaction_supprimee == 0
assert schemas_compatibles
assert ids_communs == 0

print("\nCOUCHE SILVER VALIDEE AVEC SUCCES")

spark.stop()
