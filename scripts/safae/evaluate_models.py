
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator

import json
import gc
import math

spark = (
    SparkSession.builder
    .appName("Safae_Evaluation_MLlib")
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

# 1. Lecture des datasets

validation = spark.read.format("delta").load(
    BASE + "/ml_validation"
)

test = spark.read.format("delta").load(
    BASE + "/ml_test"
)

model_names = [
    "linear_regression",
    "random_forest",
    "gradient_boosted_trees"
]

# 2. Fonction de calcul des metriques

def evaluate(predictions):

    scores = {}

    for metric in ["mae", "rmse", "r2"]:

        evaluator = RegressionEvaluator(
            labelCol="label",
            predictionCol="prediction",
            metricName=metric
        )

        scores[metric] = float(
            evaluator.evaluate(predictions)
        )

    assert all(
        math.isfinite(v) for v in scores.values()
    )

    return scores


def predict(name, dataset):

    if name == "baseline_7j":
        return dataset.withColumn(
            "prediction",
            F.col("moyenne_7j")
        )

    model = PipelineModel.load(
        MODELS + "/" + name
    )

    return model.transform(dataset).withColumn(
        "prediction",
        F.greatest(
            F.lit(0.0),
            F.col("prediction")
        )
    )


# 3. Evaluation sur Validation

print("\n===== EVALUATION MLLIB - SAFAE ASSAL =====")

print("Lignes Validation :", validation.count())
print("Lignes Test :", test.count())

results = []

for name in ["baseline_7j"] + model_names:

    print("\n===== MODELE :", name, "=====")

    predictions = predict(name, validation)

    scores = evaluate(predictions)

    results.append({
        "model": name,
        "dataset": "validation",
        **scores
    })

    print("MAE :", round(scores["mae"], 4))
    print("RMSE :", round(scores["rmse"], 4))
    print("R2 :", round(scores["r2"], 4))

    del predictions
    gc.collect()
    spark.catalog.clearCache()

# 4. Classement des modeles

results.sort(key=lambda x: x["rmse"])

print("\n===== CLASSEMENT SUR VALIDATION =====")

for i, result in enumerate(results, 1):

    print(
        i,
        result["model"],
        "| MAE :", round(result["mae"], 4),
        "| RMSE :", round(result["rmse"], 4),
        "| R2 :", round(result["r2"], 4)
    )

# 5. Selection du meilleur modele ML

best_ml = min(
    [
        r for r in results
        if r["model"] != "baseline_7j"
    ],
    key=lambda x: x["rmse"]
)

best = results[0]

print("\n===== MEILLEUR MODELE ML =====")
print("Modele :", best_ml["model"])
print("RMSE :", round(best_ml["rmse"], 4))

print("\n===== MEILLEURE METHODE GLOBALE =====")
print("Methode :", best["model"])

baseline = next(
    r for r in results
    if r["model"] == "baseline_7j"
)

amelioration = (
    (baseline["rmse"] - best_ml["rmse"])
    / baseline["rmse"]
) * 100

print(
    "Amelioration ML par rapport a Baseline :",
    round(amelioration, 2),
    "%"
)

# 6. Evaluation finale sur Test

test_predictions = predict(
    best_ml["model"], test
)

test_scores = evaluate(test_predictions)

baseline_test = evaluate(
    predict("baseline_7j", test)
)

print("\n===== EVALUATION FINALE SUR TEST =====")

print("Modele :", best_ml["model"])
print("MAE Test :", round(test_scores["mae"], 4))
print("RMSE Test :", round(test_scores["rmse"], 4))
print("R2 Test :", round(test_scores["r2"], 4))

print("\n===== BASELINE SUR TEST =====")

print("MAE :", round(baseline_test["mae"], 4))
print("RMSE :", round(baseline_test["rmse"], 4))
print("R2 :", round(baseline_test["r2"], 4))

# 7. Sauvegarde des predictions

predictions_finales = (
    test_predictions.select(
        "date_vente",
        "produit_id",
        "magasin_id",
        F.col("label").alias("quantite_reelle"),
        F.round("prediction", 2)
        .alias("quantite_predite")
    )
    .withColumn(
        "erreur_absolue",
        F.abs(
            F.col("quantite_reelle")
            - F.col("quantite_predite")
        )
    )
)

predictions_finales.write.format("delta") \
    .mode("overwrite") \
    .save(BASE + "/ml_predictions_test")

print("\n===== APERCU DES PREDICTIONS =====")

predictions_finales.orderBy(
    "date_vente",
    "produit_id",
    "magasin_id"
).show(10, truncate=False)

# 8. Sauvegarde du classement

spark.createDataFrame(results) \
    .write.format("delta") \
    .mode("overwrite") \
    .save(BASE + "/ml_model_comparison")

# 9. Sauvegarde du rapport JSON

report = {
    "validation_results": results,
    "best_ml_model": best_ml["model"],
    "best_overall_method": best["model"],
    "improvement_percent": amelioration,
    "test_metrics": test_scores,
    "baseline_test_metrics": baseline_test
}

with open(
    ROOT + "/docs/ml_evaluation_report.json",
    "w",
    encoding="utf-8"
) as f:
    json.dump(report, f, indent=4)

# 10. Tests de validation

assert len(results) == 4

assert predictions_finales.count() == test.count()

assert predictions_finales.filter(
    F.col("quantite_predite").isNull()
    | (F.col("quantite_predite") < 0)
).count() == 0

print("\nTEST COMPARAISON DES MODELES : OK")
print("TEST NOMBRE DE PREDICTIONS : OK")
print("TEST VALIDITE DES PREDICTIONS : OK")

print("\nEVALUATION MLLIB TERMINEE AVEC SUCCES")

spark.stop()
