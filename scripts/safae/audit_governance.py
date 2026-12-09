
import pandas as pd
import json

from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]

DATA = ROOT / "dashboard/data"
REPORTS = ROOT / "governance/reports"

REPORTS.mkdir(parents=True, exist_ok=True)

print("\n===== AUDIT GOUVERNANCE - SAFAE ASSAL =====")

# 1. Champs personnels potentiels
sensitive_fields = {
    "nom", "prenom", "email", "telephone",
    "adresse", "cin", "password", "client_id",
    "numero_carte", "iban", "customer_id",
    "phone", "first_name", "last_name"
}

# 2. Audit des fichiers decisionnels
results = []

for path in sorted(DATA.glob("*.csv")):

    df = pd.read_csv(path)

    detected = [
        col for col in df.columns
        if col.lower().strip() in sensitive_fields
    ]

    result = {
        "fichier": path.name,
        "lignes": len(df),
        "colonnes": len(df.columns),
        "champs_personnels_detectes": detected,
        "status": "OK" if not detected else "ALERTE"
    }

    results.append(result)

    print(
        path.name,
        "| Lignes :", len(df),
        "| Champs sensibles :", len(detected),
        "|", result["status"]
    )

# 3. Verification de la tracabilite
required_reports = [
    "quality_report.json",
    "quality_cdc_report.json",
    "ml_training_report.json",
    "ml_evaluation_report.json"
]

traceability = {
    name: (ROOT / "docs" / name).exists()
    for name in required_reports
}

print("\n===== TRACABILITE =====")

for name, exists in traceability.items():
    print(name, ":", "OK" if exists else "ABSENT")

# 4. Verification des resultats
assert len(results) == 13

assert all(
    item["status"] == "OK"
    for item in results
)

assert all(traceability.values())

# 5. Rapport d'audit
report = {
    "author": "Safae Assal",
    "project": "Supermarket Big Data",
    "audit_date": datetime.now(timezone.utc).isoformat(),
    "data_type": "synthetic_sales_data",
    "files_audited": len(results),
    "personal_field_names_detected": 0,
    "traceability": traceability,
    "details": results,
    "status": "success",
    "limitations": (
        "Audit des noms de colonnes uniquement. "
        "Ne constitue pas une certification RGPD."
    )
}

path = REPORTS / "governance_audit.json"

with open(path, "w", encoding="utf-8") as f:
    json.dump(report, f, indent=4, ensure_ascii=False)

print("\n===== RESUME GOUVERNANCE =====")

print("Fichiers audites :", len(results))
print("Champs personnels detectes : 0")
print("Rapports de tracabilite :", len(traceability))

print("TEST AUDIT DES FICHIERS : OK")
print("TEST CHAMPS PERSONNELS : OK")
print("TEST TRACABILITE : OK")

print("Rapport sauvegarde :", path)

print("\nAUDIT GOUVERNANCE TERMINE AVEC SUCCES")
