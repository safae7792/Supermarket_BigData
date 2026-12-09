
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Diagnostic_Montants")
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

df = spark.read.format("delta").load(
    "/home/jovyan/work/lakehouse/bronze/ventes_batch"
)

df = df.withColumn(
    "montant_calcule",
    F.round(
        F.col("quantite").cast("int") *
        F.col("prix_unitaire").cast("decimal(10,2)") *
        (1 - F.col("remise").cast("int") / 100),
        2
    )
)

df = df.withColumn(
    "ecart",
    F.abs(
        F.col("montant_total").cast("decimal(12,2)") -
        F.col("montant_calcule")
    ).cast("decimal(12,2)")
)

anomalies = df.filter(F.col("ecart") > 0)

print("\n===== DIAGNOSTIC DES MONTANTS =====")

anomalies.select(
    "transaction_id",
    "quantite",
    "prix_unitaire",
    "remise",
    "montant_total",
    "montant_calcule",
    "ecart"
).show(10, truncate=False)

print("Nombre anomalies :", anomalies.count())

print("\n===== REPARTITION DES ECARTS =====")

anomalies.groupBy("ecart").count().orderBy("ecart").show()

anomalies.agg(
    F.max("ecart").alias("ecart_maximal")
).show()

spark.stop()
