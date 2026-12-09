
import json
from pathlib import Path
import mlflow
from mlflow.tracking import MlflowClient

ROOT = Path(__file__).resolve().parents[2]

# 1. Configuration du stockage MLflow
mlflow.set_tracking_uri("sqlite:///mlflow.db")

EXPERIMENT = "Supermarket_Sales_Prediction"

mlflow.set_experiment(EXPERIMENT)

# 2. Lecture des rapports existants
with open(
    ROOT / "docs/ml_training_report.json",
    encoding="utf-8"
) as f:
    training = json.load(f)

with open(
    ROOT / "docs/ml_evaluation_report.json",
    encoding="utf-8"
) as f:
    evaluation = json.load(f)

training_map = {
    item["model"]: item
    for item in training
}

best_model = evaluation["best_ml_model"]

# 3. Parametres utilises pendant l'entrainement
parameters = {
    "linear_regression": {
        "maxIter": 30,
        "regParam": 0.1
    },
    "random_forest": {
        "numTrees": 20,
        "maxDepth": 5,
        "maxBins": 32,
        "seed": 42
    },
    "gradient_boosted_trees": {
        "maxIter": 15,
        "maxDepth": 4,
        "maxBins": 32,
        "seed": 42
    },
    "baseline_7j": {
        "window_days": 7
    }
}

print("\n===== MLFLOW TRACKING - SAFAE ASSAL =====")
print("MLflow :", mlflow.__version__)
print("Experience :", EXPERIMENT)

run_ids = []

# 4. Enregistrement des experimentations
for result in evaluation["validation_results"]:

    name = result["model"]

    with mlflow.start_run(run_name=name) as run:

        mlflow.set_tag("author", "Safae Assal")
        mlflow.set_tag("project", "Supermarket Big Data")
        mlflow.set_tag("tracking_type", "retrospective")

        mlflow.set_tag(
            "selected_model",
            str(name == best_model).lower()
        )

        mlflow.log_param("model", name)
        mlflow.log_param("spark_version", "4.0.0")
        mlflow.log_param("target", "quantite_vendue")
        mlflow.log_param("validation_rows", 2385)

        mlflow.log_params(parameters[name])

        # Metriques de validation
        mlflow.log_metrics({
            "validation_mae": result["mae"],
            "validation_rmse": result["rmse"],
            "validation_r2": result["r2"]
        })

        # Informations d'entrainement
        if name in training_map:

            info = training_map[name]

            mlflow.log_param(
                "training_rows",
                info["training_rows"]
            )

            mlflow.log_metric(
                "training_seconds",
                info["training_seconds"]
            )

            # Association du pipeline Spark sauvegarde
            model_path = ROOT / "models" / "safae" / name

            assert model_path.is_dir()

            mlflow.log_artifacts(
                str(model_path),
                artifact_path="spark_pipeline"
            )

        # Metriques du meilleur modele sur Test
        if name == best_model:

            metrics = evaluation["test_metrics"]

            mlflow.log_metrics({
                "test_mae": metrics["mae"],
                "test_rmse": metrics["rmse"],
                "test_r2": metrics["r2"],
                "improvement_percent":
                    evaluation["improvement_percent"]
            })

            mlflow.log_param("test_rows", 2340)

        # Metriques de la baseline sur Test
        if name == "baseline_7j":

            metrics = evaluation["baseline_test_metrics"]

            mlflow.log_metrics({
                "test_mae": metrics["mae"],
                "test_rmse": metrics["rmse"],
                "test_r2": metrics["r2"]
            })

        # Sauvegarde des rapports et scripts sources
        mlflow.log_artifact(
            str(ROOT / "docs/ml_training_report.json"),
            artifact_path="reports"
        )

        mlflow.log_artifact(
            str(ROOT / "docs/ml_evaluation_report.json"),
            artifact_path="reports"
        )

        mlflow.log_artifact(
            str(ROOT / "scripts/safae/train_models.py"),
            artifact_path="scripts"
        )

        mlflow.log_artifact(
            str(ROOT / "scripts/safae/evaluate_models.py"),
            artifact_path="scripts"
        )

        run_ids.append(run.info.run_id)

        print("\nModele :", name)
        print("RMSE :", round(result["rmse"], 4))
        print("Run ID :", run.info.run_id)
        print("Enregistrement MLflow : OK")

# 5. Verification des experimentations
client = MlflowClient()

assert len(run_ids) == 4

for run_id in run_ids:

    run = client.get_run(run_id)

    assert run.info.status == "FINISHED"

    assert "validation_rmse" in run.data.metrics

print("\n===== RESUME MLFLOW =====")

print("Experimentations enregistrees :", len(run_ids))
print("Meilleur modele :", best_model)
print("TEST ENREGISTREMENT : OK")
print("TEST METRIQUES : OK")
print("TEST STATUT DES RUNS : OK")

print("\nMLFLOW TRACKING TERMINE AVEC SUCCES")
