import pandas as pd
import json
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]
REPORTS = ROOT / "governance/reports"

REPORTS.mkdir(parents=True, exist_ok=True)

print("\n===== AUDIT GOUVERNANCE DU PROJET COMMUN =====")

sensitive_fields = {
    "nom", "prenom", "email", "telephone",
    "adresse", "cin", "password", "client_id",
    "numero_carte", "iban", "customer_id",
    "phone", "first_name", "last_name",
    "date_naissance", "birth_date",
    "credit_card", "card_number",
    "national_id", "secret", "token"
}

results = []
file_counts = {}

# 1. Audit des deux dashboards

for environment, folder in [
    ("original", "dashboard/data"),
    ("test_cdc", "dashboard_test/data")
]:

    print("\n===== ENVIRONNEMENT :", environment, "=====")

    files = sorted((ROOT / folder).glob("*.csv"))
    file_counts[environment] = len(files)

    for path in files:

        df = pd.read_csv(path)

        detected = [
            col for col in df.columns
            if col.lower().strip() in sensitive_fields
        ]

        results.append({
            "environment": environment,
            "file": path.name,
            "rows": len(df),
            "columns": len(df.columns),
            "sensitive_fields": detected,
            "status": "OK" if not detected else "ALERTE"
        })

        print(
            path.name,
            "| Lignes :", len(df),
            "| Champs sensibles :", len(detected),
            "|", "OK" if not detected else "ALERTE"
        )

# 2. Tracabilite

required_reports = [
    "quality_report.json",
    "quality_cdc_report.json",
    "quality_cdc_test_report.json",
    "ml_training_report.json",
    "ml_evaluation_report.json"
]

traceability = {
    name: (ROOT / "docs" / name).is_file()
    for name in required_reports
}

print("\n===== TRACABILITE =====")

for name, exists in traceability.items():
    print(name, ":", "OK" if exists else "ABSENT")

# 3. Verification des rapports qualite

quality_results = {}

for name in required_reports[:3]:

    path = ROOT / "docs" / name

    if not path.is_file():
        quality_results[name] = {
            "success": False,
            "error": "Rapport absent"
        }
        continue

    report = json.loads(
        path.read_text(encoding="utf-8-sig")
    )

    stats = report["statistics"]

    quality_results[name] = {
        "success": (
            report.get("success") is True
            and stats["success_percent"] == 100
            and stats["evaluated_expectations"] > 0
            and stats["unsuccessful_expectations"] == 0
        ),
        "rules": stats["evaluated_expectations"],
        "passed": stats["successful_expectations"],
        "percent": stats["success_percent"]
    }

    print(
        name,
        "| Qualite :", stats["success_percent"],
        "%"
    )

# 4. Verification des tables Delta

tables = [
    "bronze/ventes_batch",
    "bronze/ventes_streaming",
    "silver/ventes_batch",
    "silver/ventes_streaming",
    "gold/ventes_gold",
    "bronze/ventes_streaming_test",
    "silver/ventes_streaming_test",
    "gold/ventes_gold_test"
]

delta_checks = {
    name: (
        ROOT / "lakehouse" / name / "_delta_log"
    ).is_dir()
    for name in tables
}

print("\n===== TABLES DELTA =====")

for name, exists in delta_checks.items():
    print(name, ":", "OK" if exists else "ABSENT")

# 5. Bilan des controles

checks = {
    "original_csv": file_counts.get("original") == 13,
    "test_csv": file_counts.get("test_cdc") == 13,
    "sensitive_column_names": all(
        item["status"] == "OK" for item in results
    ),
    "traceability": all(traceability.values()),
    "quality_reports": all(
        item["success"] for item in quality_results.values()
    ),
    "delta_log_directories": all(delta_checks.values())
}

success = all(checks.values())

# 6. Rapport final

report = {
    "authors": ["Safae Assal", "Imane Mtal"],
    "project": "Supermarket Big Data",
    "audit_date": datetime.now(timezone.utc).isoformat(),
    "data_type": "synthetic_sales_data",
    "files_audited": len(results),
    "files_by_environment": file_counts,
    "sensitive_fields_detected": sum(
        len(item["sensitive_fields"]) for item in results
    ),
    "traceability": traceability,
    "quality_results": quality_results,
    "delta_tables": delta_checks,
    "checks": checks,
    "details": results,
    "status": "success" if success else "failed",
    "limitations": [
        "Audit des noms de colonnes uniquement.",
        "Verification de presence des rapports et journaux Delta.",
        "Les controles ne constituent pas une certification RGPD.",
        "Les acces et secrets doivent etre audites separement."
    ]
}

path = REPORTS / "governance_final_audit.json"

path.write_text(
    json.dumps(report, indent=4, ensure_ascii=False),
    encoding="utf-8"
)

print("\n===== RESUME FINAL =====")
print("Fichiers audites :", len(results))
print("Rapports verifies :", sum(traceability.values()))
print("Tables Delta presentes :", sum(delta_checks.values()))

for name, ok in checks.items():
    print(name, ":", "OK" if ok else "ECHEC")

print("Tests reussis :", sum(checks.values()), "/", len(checks))
print("Rapport :", path)

if not success:
    raise SystemExit("AUDIT GOUVERNANCE EN ECHEC")

print("\nAUDIT FINAL GOUVERNANCE REUSSI")
