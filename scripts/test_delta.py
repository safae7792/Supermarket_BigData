
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Supermarket_Delta_Test")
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

print("Spark version :", spark.version)

# Creation des donnees de test
df = spark.createDataFrame(
    [
        (1, "Lait", 25.50),
        (2, "Pain", 10.00),
        (3, "Riz", 32.40)
    ],
    ["id", "produit", "montant"]
)

path = "/home/jovyan/work/lakehouse/test_delta"

# Ecriture au format Delta
df.write.format("delta").mode("overwrite").save(path)

# Lecture des donnees Delta
resultat = spark.read.format("delta").load(path)

resultat.show()

print("Nombre de lignes :", resultat.count())
print("DELTA LAKE FONCTIONNE CORRECTEMENT")

spark.stop()
