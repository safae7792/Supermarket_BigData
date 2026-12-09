
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

spark = (
    SparkSession.builder
    .appName("Supermarket_Bronze_Batch")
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

# Chemins
source_path = (
    "/home/jovyan/work/data/ventes_historiques.csv"
)

bronze_path = (
    "/home/jovyan/work/lakehouse/bronze/ventes_batch"
)

# Lecture des donnees brutes
df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv(source_path)
)

# Ajout des metadonnees d'ingestion
bronze_df = (
    df
    .withColumn("date_ingestion", current_timestamp())
    .withColumn("source", lit("CSV_BATCH"))
)

# Stockage Delta Lake
bronze_df.write.format("delta").mode("overwrite").save(
    bronze_path
)

# Verification du stockage
resultat = spark.read.format("delta").load(bronze_path)

print("\n===== COUCHE BRONZE BATCH =====")

resultat.show(5, truncate=False)

print("Nombre de transactions :", resultat.count())
print("Nombre de colonnes :", len(resultat.columns))
print("Format de stockage : Delta Lake")
print("Source : CSV_BATCH")
print("Chemin :", bronze_path)

print("\nCOUCHE BRONZE BATCH TERMINEE")

spark.stop()
