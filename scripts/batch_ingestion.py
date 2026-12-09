
from pyspark.sql import SparkSession

# Initialisation de Spark
spark = (
    SparkSession.builder
    .appName("Supermarket_Batch_Ingestion")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("Spark initialise avec succes !")
print("Version Spark :", spark.version)

# Chemin du dataset historique
path = "/home/jovyan/work/data/ventes_historiques.csv"

# Lecture du fichier CSV
df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(path)
)

# Affichage de la structure
print("\n===== SCHEMA DES DONNEES =====")
df.printSchema()

# Affichage des premieres transactions
print("\n===== APERCU DES DONNEES =====")
df.show(10, truncate=False)

# Verification du nombre de transactions
print("\n===== RESULTATS INGESTION BATCH =====")
print("Nombre de transactions :", df.count())
print("Nombre de colonnes :", len(df.columns))
print("Nombre de partitions :", df.rdd.getNumPartitions())

print("\nINGESTION BATCH TERMINEE")

spark.stop()
