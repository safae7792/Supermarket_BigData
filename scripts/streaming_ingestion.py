
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, get_json_object

spark = (
    SparkSession.builder
    .appName("Supermarket_Streaming_Ingestion")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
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

# Conversion des messages Kafka en JSON
events = kafka_df.selectExpr(
    "CAST(key AS STRING) AS key",
    "CAST(value AS STRING) AS value",
    "partition",
    "offset",
    "timestamp"
)

# Extraction des informations
ventes = events.select(
    get_json_object(col("key"), "$.transaction_id")
        .alias("transaction_id"),

    get_json_object(col("value"), "$.after.produit")
        .alias("produit"),

    get_json_object(col("value"), "$.after.quantite")
        .alias("quantite"),

    get_json_object(col("value"), "$.after.montant_total")
        .alias("montant_total"),

    get_json_object(col("value"), "$.op")
        .alias("operation"),

    col("offset"),
    col("timestamp")
)

print("STREAMING DEMARRE AVEC SUCCES")

# Affichage des evenements en temps reel
query = (
    ventes.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
