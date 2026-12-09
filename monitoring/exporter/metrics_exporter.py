
import json
import time
import urllib.request
from pathlib import Path

from prometheus_client import Gauge, start_http_server
from delta_metrics import collect_delta

BASE = Path("/home/jovyan/work")
DOCS = BASE / "docs"

# ==========================================
# 1. METRIQUES DE QUALITE
# ==========================================

quality_percent = Gauge(
    "supermarket_quality_percent",
    "Pourcentage de reussite des controles",
    ["pipeline"]
)

quality_rules = Gauge(
    "supermarket_quality_rules",
    "Nombre de regles de qualite",
    ["pipeline"]
)

quality_passed = Gauge(
    "supermarket_quality_passed",
    "Nombre de regles reussies",
    ["pipeline"]
)

quality_failed = Gauge(
    "supermarket_quality_failed",
    "Nombre de regles echouees",
    ["pipeline"]
)

quality_status = Gauge(
    "supermarket_quality_status",
    "Etat de la validation qualite",
    ["pipeline"]
)

report_available = Gauge(
    "supermarket_report_available",
    "Disponibilite du rapport qualite",
    ["pipeline"]
)

report_timestamp = Gauge(
    "supermarket_report_timestamp_seconds",
    "Date de modification du rapport",
    ["pipeline"]
)

# ==========================================
# 2. METRIQUES DEBEZIUM
# ==========================================

connector_status = Gauge(
    "supermarket_connector_status",
    "Etat du connecteur Debezium"
)

connector_tasks = Gauge(
    "supermarket_connector_running_tasks",
    "Nombre de taches Debezium actives"
)

# ==========================================
# 3. COLLECTE DE LA QUALITE
# ==========================================

def collect_quality(pipeline, filename):

    path = DOCS / filename

    try:

        with open(path, encoding="utf-8") as f:
            report = json.load(f)

        stats = report["statistics"]

        quality_percent.labels(pipeline).set(
            stats["success_percent"]
        )

        quality_rules.labels(pipeline).set(
            stats["evaluated_expectations"]
        )

        quality_passed.labels(pipeline).set(
            stats["successful_expectations"]
        )

        quality_failed.labels(pipeline).set(
            stats["unsuccessful_expectations"]
        )

        quality_status.labels(pipeline).set(
            int(report["success"])
        )

        report_available.labels(pipeline).set(1)

        report_timestamp.labels(pipeline).set(
            path.stat().st_mtime
        )

    except Exception as e:

        report_available.labels(pipeline).set(0)

        for metric in [
            quality_percent,
            quality_rules,
            quality_passed,
            quality_failed,
            quality_status,
            report_timestamp
        ]:
            metric.labels(pipeline).set(float("nan"))

        print("Erreur qualite :", e, flush=True)

# ==========================================
# 4. COLLECTE DEBEZIUM
# ==========================================

def collect_debezium():

    url = (
        "http://connect:8083/connectors/"
        "supermarket-connector/status"
    )

    try:

        with urllib.request.urlopen(url, timeout=5) as r:
            data = json.load(r)

        connector_status.set(
            int(data["connector"]["state"] == "RUNNING")
        )

        running = sum(
            task["state"] == "RUNNING"
            for task in data["tasks"]
        )

        connector_tasks.set(running)

    except Exception as e:

        connector_status.set(0)
        connector_tasks.set(float("nan"))

        print("Erreur Debezium :", e, flush=True)

# ==========================================
# 5. DEMARRAGE DE L'EXPORTATEUR
# ==========================================

if __name__ == "__main__":

    start_http_server(8000, addr="0.0.0.0")

    print("=" * 50, flush=True)
    print("EXPORTATEUR SUPERMARKET BIG DATA", flush=True)
    print("Port : 8000", flush=True)
    print("=" * 50, flush=True)

    while True:

        # Qualite Batch
        collect_quality(
            "batch",
            "quality_report.json"
        )

        # Qualite CDC
        collect_quality(
            "cdc",
            "quality_cdc_report.json"
        )

        collect_quality(
            "cdc_test",
            "quality_cdc_test_report.json"
        )

        # Etat Debezium
        collect_debezium()

        # Transactions Bronze et Silver
        collect_delta()

        print(
            "METRIQUES ACTUALISEES",
            flush=True
        )

        time.sleep(15)

