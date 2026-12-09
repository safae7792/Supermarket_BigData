
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    StringIndexer,
    OneHotEncoder,
    VectorAssembler
)
from pyspark.ml.regression import (
    LinearRegression,
    RandomForestRegressor,
    GBTRegressor
)

import os
import time
import json
import gc

spark = (
    SparkSession.builder
    .appName("Safae_Entrainement_MLlib")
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
MODELS = ROOT + "/models/safae"

os.makedirs(MODELS, exist_ok=True)

# 1. Lecture des donnees Train
train = spark.read.format("delta").load(
    BASE + "/ml_train"
)

nb_train = train.count()

print("\n===== ENTRAINEMENT MLLIB - SAFAE ASSAL =====")
print("Spark :", spark.version)
print("Donnees Train :", nb_train)

# 2. Encodage des variables categorielles
indexer = StringIndexer(
    inputCols=["produit_id", "magasin_id"],
    outputCols=["produit_index", "magasin_index"],
    handleInvalid="keep"
)

encoder = OneHotEncoder(
    inputCols=["produit_index", "magasin_index"],
    outputCols=["produit_vec", "magasin_vec"],
    handleInvalid="keep"
)

# 3. Variables explicatives
feature_cols = [
    "produit_vec",
    "magasin_vec",
    "mois",
    "jour",
    "jour_semaine",
    "semaine",
    "trimestre",
    "weekend",
    "lag_1",
    "lag_7",
    "lag_14",
    "moyenne_7j",
    "moyenne_14j"
]

assembler = VectorAssembler(
    inputCols=feature_cols,
    outputCol="features"
)

# 4. Definition des modeles
models = {
    "linear_regression": LinearRegression(
        featuresCol="features",
        labelCol="label",
        maxIter=30,
        regParam=0.1
    ),

    "random_forest": RandomForestRegressor(
        featuresCol="features",
        labelCol="label",
        numTrees=20,
        maxDepth=5,
        maxBins=32,
        maxMemoryInMB=64,
        seed=42
    ),

    "gradient_boosted_trees": GBTRegressor(
        featuresCol="features",
        labelCol="label",
        maxIter=15,
        maxDepth=4,
        maxBins=32,
        maxMemoryInMB=64,
        seed=42
    )
}

# 5. Entrainement successif
results = []

for name, estimator in models.items():

    print("\n===== MODELE :", name, "=====")
    print("Entrainement en cours...", flush=True)

    start = time.time()

    pipeline = Pipeline(
        stages=[
            indexer,
            encoder,
            assembler,
            estimator
        ]
    )

    model = pipeline.fit(train)

    duration = round(time.time() - start, 2)

    # 6. Sauvegarde du pipeline complet
    path = MODELS + "/" + name

    model.write().overwrite().save(path)

    results.append({
        "model": name,
        "training_seconds": duration,
        "training_rows": nb_train,
        "path": path,
        "status": "success"
    })

    print("Entrainement : OK")
    print("Duree :", duration, "secondes")
    print("Modele sauvegarde :", path)

    del model
    gc.collect()
    spark.catalog.clearCache()

# 7. Rapport d'entrainement
report = ROOT + "/docs/ml_training_report.json"

with open(report, "w", encoding="utf-8") as f:
    json.dump(results, f, indent=4)

print("\n===== RESUME DE L'ENTRAINEMENT =====")

for result in results:
    print(
        result["model"],
        ": OK -",
        result["training_seconds"],
        "secondes"
    )

assert len(results) == 3

print("\nNombre de modeles entraines :", len(results))
print("Rapport sauvegarde :", report)

print("\nENTRAINEMENT MLLIB TERMINE AVEC SUCCES")

spark.stop()

