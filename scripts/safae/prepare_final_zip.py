
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED

ROOT = Path(__file__).resolve().parents[2]

OUTPUT = ROOT.parent / "Supermarket_Safae_Final.zip"

elements = [
    "scripts/safae",
    "airflow/dags/supermarket_final_pipeline.py",
    "dashboard",
    "governance",
    "models/safae",
    "lakehouse/gold",
    "docs/ml_training_report.json",
    "docs/ml_evaluation_report.json",
    "requirements_safae.txt",
    "mlflow.db",
    ".gitignore"
]

for optional in ["mlruns", "mlartifacts"]:
    if (ROOT / optional).exists():
        elements.append(optional)

excluded = {
    "__pycache__",
    ".venv",
    ".venv_mlflow",
    ".env",
    "secrets.toml"
}

for element in elements:
    assert (ROOT / element).exists(), f"Absent : {element}"

print("===== CREATION ARCHIVE FINALE =====")

count = 0

with ZipFile(
    OUTPUT,
    "w",
    compression=ZIP_DEFLATED,
    compresslevel=6
) as archive:

    for element in elements:

        path = ROOT / element

        files = [path] if path.is_file() else path.rglob("*")

        for file in files:

            if not file.is_file():
                continue

            if any(part in excluded for part in file.parts):
                continue

            if file.suffix in {".pyc", ".log", ".key", ".pem"}:
                continue

            if file.name.startswith(".env"):
                continue

            archive.write(
                file,
                file.relative_to(ROOT)
            )

            count += 1

        print("Ajoute :", element)

with ZipFile(OUTPUT, "r") as archive:
    assert archive.testzip() is None

print("\n===== VALIDATION FINALE ZIP =====")

print("Nombre de fichiers :", count)
print("Taille (Mo) :", round(
    OUTPUT.stat().st_size / (1024 ** 2), 2
))

print("Emplacement :", OUTPUT)
print("TEST INTEGRITE ZIP : OK")
print("ARCHIVE SAFAE CREEE AVEC SUCCES")
