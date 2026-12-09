
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

spark = (
    SparkSession.builder
    .appName("Supermarket_Bronze_Streaming_Test")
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

# Lecture des evenements Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "supermarket.supermarket.ventes")
    .option("startingOffsets", "earliest")
    .load()
)

# Conservation des messages bruts
bronze_df = (
    kafka_df.selectExpr(
        "CAST(key AS STRING) AS key",
        "CAST(value AS STRING) AS value",
        "topic",
        "partition",
        "offset",
        "timestamp"
    )
    .withColumn("date_ingestion", current_timestamp())
    .withColumn("source", lit("KAFKA_CDC"))
)

# Chemins de stockage
bronze_path = (
    "/home/jovyan/work/lakehouse/bronze/ventes_streaming_test"
)

checkpoint_path = (
    "/home/jovyan/work/lakehouse/checkpoints/bronze_streaming_test"
)

# Stockage des evenements dans Delta Lake
query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .start(bronze_path)
)

query.awaitTermination()

# Verification
resultat = spark.read.format("delta").load(bronze_path)

print("\n===== COUCHE BRONZE STREAMING =====")

resultat.select(
    "key",
    "partition",
    "offset",
    "source"
).orderBy("offset").show(20, truncate=False)

print("Nombre de messages :", resultat.count())
print("Nombre de colonnes :", len(resultat.columns))
print("Format : Delta Lake")
print("COUCHE BRONZE STREAMING TERMINEE")

spark.stop()


