
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("Safae_Feature_Engineering")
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

BASE = "/home/jovyan/work/lakehouse/gold"

# 1. Lecture des ventes historiques
gold = spark.read.format("delta").load(
    BASE + "/ventes_gold_test"
)

historique = gold.filter(
    (F.col("annee") == 2025)
    & (F.col("source") == "CSV_BATCH")
)

# 2. Quantite vendue par jour, produit et magasin
daily = historique.groupBy(
    "date_vente",
    "produit_id",
    "magasin_id"
).agg(
    F.sum("quantite").cast("double").alias("label")
)

# 3. Calendrier complet
dates = spark.sql("""
    SELECT explode(
        sequence(
            to_date('2025-01-01'),
            to_date('2025-12-31'),
            interval 1 day
        )
    ) AS date_vente
""")

produits_magasins = historique.select(
    "produit_id", "magasin_id"
).distinct()

calendrier = dates.crossJoin(produits_magasins)

daily = calendrier.join(
    daily,
    ["date_vente", "produit_id", "magasin_id"],
    "left"
).fillna({"label": 0.0})

# 4. Variables calendaires
features = (
    daily
    .withColumn("mois", F.month("date_vente"))
    .withColumn("jour", F.dayofmonth("date_vente"))
    .withColumn("jour_semaine", F.dayofweek("date_vente"))
    .withColumn("semaine", F.weekofyear("date_vente"))
    .withColumn("trimestre", F.quarter("date_vente"))
    .withColumn(
        "weekend",
        F.when(
            F.col("jour_semaine").isin(1, 7), 1
        ).otherwise(0)
    )
)

# 5. Fenetre temporelle par produit et magasin
w = Window.partitionBy(
    "produit_id", "magasin_id"
).orderBy("date_vente")

# 6. Historique des ventes
features = (
    features
    .withColumn("lag_1", F.lag("label", 1).over(w))
    .withColumn("lag_7", F.lag("label", 7).over(w))
    .withColumn("lag_14", F.lag("label", 14).over(w))
    .withColumn(
        "moyenne_7j",
        F.avg("label").over(w.rowsBetween(-7, -1))
    )
    .withColumn(
        "moyenne_14j",
        F.avg("label").over(w.rowsBetween(-14, -1))
    )
)

# 7. Suppression des lignes sans historique
features = features.dropna(
    subset=[
        "lag_1",
        "lag_7",
        "lag_14",
        "moyenne_7j",
        "moyenne_14j"
    ]
)

# 8. Separation chronologique
train = features.filter(
    F.col("date_vente") <= "2025-09-17"
)

validation = features.filter(
    (F.col("date_vente") > "2025-09-17")
    & (F.col("date_vente") <= "2025-11-09")
)

test = features.filter(
    F.col("date_vente") > "2025-11-09"
)

# 9. Sauvegarde des datasets ML
datasets = {
    "ml_features": features,
    "ml_train": train,
    "ml_validation": validation,
    "ml_test": test
}

for nom, df in datasets.items():
    df.write.format("delta").mode("overwrite").save(
        BASE + "/" + nom
    )
    print("Dataset cree :", nom)

# 10. Verification
nb_features = features.count()
nb_train = train.count()
nb_validation = validation.count()
nb_test = test.count()

print("\n===== FEATURE ENGINEERING - SAFAE ASSAL =====")

print("Transactions historiques :", historique.count())
print("Lignes journalieres :", daily.count())
print("Lignes exploitables :", nb_features)
print("Nombre de colonnes :", len(features.columns))

print("\n===== SEPARATION DES DONNEES =====")

print("Train :", nb_train)
print("Validation :", nb_validation)
print("Test :", nb_test)

print("\n===== PERIODES DES DATASETS =====")

for nom, df in [
    ("Train", train),
    ("Validation", validation),
    ("Test", test)
]:
    print(nom)
    df.agg(
        F.min("date_vente").alias("date_debut"),
        F.max("date_vente").alias("date_fin")
    ).show()

print("\n===== APERCU DES FEATURES =====")

features.orderBy(
    "produit_id", "magasin_id", "date_vente"
).show(10, truncate=False)

# 11. Tests
assert nb_features == nb_train + nb_validation + nb_test
assert nb_train > 0
assert nb_validation > 0
assert nb_test > 0

assert (
    train.agg(F.max("date_vente")).first()[0]
    < validation.agg(F.min("date_vente")).first()[0]
)

assert (
    validation.agg(F.max("date_vente")).first()[0]
    < test.agg(F.min("date_vente")).first()[0]
)

print("TEST SEPARATION DES DONNEES : OK")
print("TEST ORDRE CHRONOLOGIQUE : OK")

print("\nFEATURE ENGINEERING TERMINE AVEC SUCCES")

spark.stop()
