
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("Safae_Test_Reconciliation")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Simulation des donnees Batch
batch = spark.createDataFrame(
    [
        (1, "Lait", 25.50, "CSV_BATCH"),
        (2, "Pain", 10.00, "CSV_BATCH"),
        (3, "Riz", 18.00, "CSV_BATCH")
    ],
    ["transaction_id", "produit", "montant_total", "source"]
)

# Simulation des donnees Streaming
streaming = spark.createDataFrame(
    [
        (1, "Lait", 34.00, "KAFKA_CDC"),
        (4, "Jus", 20.00, "KAFKA_CDC")
    ],
    batch.schema
)

combined = batch.unionByName(streaming)

combined = combined.withColumn(
    "priorite",
    F.when(F.col("source") == "KAFKA_CDC", 1)
    .otherwise(0)
)

window = Window.partitionBy(
    "transaction_id"
).orderBy(F.col("priorite").desc())

gold = (
    combined
    .withColumn("rang", F.row_number().over(window))
    .filter(F.col("rang") == 1)
    .drop("rang", "priorite")
)

print("\n===== TEST RECONCILIATION - SAFAE ASSAL =====")

print("\nAVANT RECONCILIATION")
combined.show()

print("\nAPRES RECONCILIATION")
gold.orderBy("transaction_id").show()

nb_avant = combined.count()
nb_apres = gold.count()

print("Transactions avant :", nb_avant)
print("Transactions apres :", nb_apres)
print("Doublons elimines :", nb_avant - nb_apres)

transaction = gold.filter(
    F.col("transaction_id") == 1
).first()

assert nb_apres == 4
assert transaction.source == "KAFKA_CDC"
assert transaction.montant_total == 34.0

print("\nTEST 1 - Suppression des doublons : OK")
print("TEST 2 - Priorite au CDC : OK")
print("TEST 3 - Conservation du montant actualise : OK")

print("\nTOUS LES TESTS DE RECONCILIATION REUSSIS")

spark.stop()

