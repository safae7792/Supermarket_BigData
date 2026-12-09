
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml import PipelineModel

from datetime import timedelta
import json

spark = (
    SparkSession.builder
    .appName("Safae_Prediction_Optimisation")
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

ROOT = "/home/jovyan/work"
BASE = ROOT + "/lakehouse/gold"

# 1. Lecture du rapport d'evaluation
with open(
    ROOT + "/docs/ml_evaluation_report.json",
    encoding="utf-8"
) as f:
    evaluation = json.load(f)

best_model = evaluation["best_ml_model"]

# 2. Chargement du meilleur modele
model = PipelineModel.load(
    ROOT + "/models/safae/" + best_model
)

# 3. Lecture de l'historique
history = spark.read.format("delta").load(
    BASE + "/ml_features"
)

last_date = history.agg(
    F.max("date_vente")
).first()[0]

prediction_date = last_date + timedelta(days=1)

# 4. Construction des variables historiques
window = Window.partitionBy(
    "produit_id", "magasin_id"
).orderBy(F.col("date_vente").desc())

recent = (
    history
    .withColumn("rang", F.row_number().over(window))
    .filter(F.col("rang") <= 14)
)

future = recent.groupBy(
    "produit_id", "magasin_id"
).agg(
    F.max(
        F.when(F.col("rang") == 1, F.col("label"))
    ).alias("lag_1"),

    F.max(
        F.when(F.col("rang") == 7, F.col("label"))
    ).alias("lag_7"),

    F.max(
        F.when(F.col("rang") == 14, F.col("label"))
    ).alias("lag_14"),

    F.avg(
        F.when(F.col("rang") <= 7, F.col("label"))
    ).alias("moyenne_7j"),

    F.avg("label").alias("moyenne_14j")
)

# 5. Variables calendaires du lendemain
future = (
    future
    .withColumn(
        "date_vente",
        F.lit(str(prediction_date)).cast("date")
    )
    .withColumn("mois", F.month("date_vente"))
    .withColumn("jour", F.dayofmonth("date_vente"))
    .withColumn(
        "jour_semaine",
        F.dayofweek("date_vente")
    )
    .withColumn("semaine", F.weekofyear("date_vente"))
    .withColumn("trimestre", F.quarter("date_vente"))
    .withColumn(
        "weekend",
        F.when(
            F.col("jour_semaine").isin(1, 7), 1
        ).otherwise(0)
    )
)

# 6. Prediction des ventes
predictions = model.transform(future)

predictions = predictions.withColumn(
    "quantite_predite",
    F.ceil(
        F.greatest(F.lit(0.0), F.col("prediction"))
    ).cast("int")
)

# 7. Catalogue des produits
gold = spark.read.format("delta").load(
    BASE + "/ventes_gold_test"
)

catalogue = (
    gold.filter(F.col("source") == "CSV_BATCH")
    .select("produit_id", "produit", "categorie")
    .distinct()
)

predictions = predictions.join(
    catalogue,
    "produit_id",
    "left"
)

# 8. Recommandation de stock
# Hypothese : marge de securite de 15 %
predictions = (
    predictions
    .withColumn(
        "stock_securite",
        F.ceil(F.col("quantite_predite") * 0.15)
        .cast("int")
    )
    .withColumn(
        "stock_recommande",
        F.col("quantite_predite")
        + F.col("stock_securite")
    )
    .withColumn(
        "modele",
        F.lit(best_model)
    )
)

resultat = predictions.select(
    "date_vente",
    "produit_id",
    "produit",
    "categorie",
    "magasin_id",
    "quantite_predite",
    "stock_securite",
    "stock_recommande",
    "modele"
)

# 9. Sauvegarde Delta Lake
resultat.write.format("delta") \
    .mode("overwrite") \
    .save(BASE + "/predictions_ventes")

# 10. Recommandations par magasin
stocks = resultat.groupBy(
    "date_vente", "magasin_id"
).agg(
    F.sum("quantite_predite")
    .alias("ventes_prevues"),

    F.sum("stock_securite")
    .alias("stock_securite_total"),

    F.sum("stock_recommande")
    .alias("stock_recommande_total")
)

stocks.write.format("delta") \
    .mode("overwrite") \
    .save(BASE + "/recommandations_stocks")

# 11. Affichage des resultats
print("\n===== PREDICTION DES VENTES - SAFAE ASSAL =====")

print("Meilleur modele :", best_model)
print("Derniere date historique :", last_date)
print("Date de prediction :", prediction_date)
print("Nombre de predictions :", resultat.count())

print("\n===== APERCU DES PREDICTIONS =====")

resultat.orderBy(
    F.col("quantite_predite").desc()
).show(15, truncate=False)

print("\n===== RECOMMANDATIONS PAR MAGASIN =====")

stocks.orderBy("magasin_id").show(truncate=False)

print("\n===== SYNTHESE GLOBALE =====")

resultat.agg(
    F.sum("quantite_predite")
    .alias("ventes_totales_prevues"),

    F.sum("stock_securite")
    .alias("stock_securite_total"),

    F.sum("stock_recommande")
    .alias("stock_total_recommande")
).show()

# 12. Tests de validation
assert resultat.count() == 45

assert resultat.filter(
    F.col("quantite_predite").isNull()
    | (F.col("quantite_predite") < 0)
).count() == 0

assert resultat.filter(
    F.col("stock_recommande")
    < F.col("quantite_predite")
).count() == 0

assert resultat.select(
    "produit_id", "magasin_id"
).distinct().count() == 45

assert stocks.count() == 3

print("TEST NOMBRE DE PREDICTIONS : OK")
print("TEST VALIDITE DES PREDICTIONS : OK")
print("TEST STOCKS RECOMMANDES : OK")
print("TEST ABSENCE DE DOUBLONS : OK")
print("TEST NOMBRE DE MAGASINS : OK")

print("\nPREDICTION ET OPTIMISATION TERMINEES AVEC SUCCES")

spark.stop()

