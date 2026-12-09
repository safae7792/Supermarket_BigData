import json
from pathlib import Path

panels = []

def add_panel(title, query, x, y, unit="none", kind="stat"):
    panel = {
        "id": len(panels) + 1,
        "title": title,
        "type": kind,
        "datasource": "Prometheus",
        "gridPos": {
            "x": x,
            "y": y,
            "w": 8,
            "h": 5 if kind == "stat" else 8
        },
        "targets": [{
            "refId": "A",
            "expr": query,
            "instant": kind == "stat"
        }],
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "decimals": 0
            },
            "overrides": []
        },
        "options": {
            "reduceOptions": {
                "calcs": ["lastNotNull"]
            }
        }
    }
    panels.append(panel)

add_panel(
    "Qualite Batch (%)",
    'supermarket_quality_percent{pipeline="batch"}',
    0, 0, "percent"
)

add_panel(
    "Qualite CDC Test (%)",
    'supermarket_quality_percent{pipeline="cdc_test"}',
    8, 0, "percent"
)

add_panel(
    "Gold - Transactions Test",
    'supermarket_table_rows{layer="gold",pipeline="reconciliation_test"}',
    16, 0
)

add_panel(
    "Bronze Batch",
    'supermarket_table_rows{layer="bronze",pipeline="batch"}',
    0, 5
)

add_panel(
    "Silver Batch",
    'supermarket_table_rows{layer="silver",pipeline="batch"}',
    8, 5
)

add_panel(
    "Bronze Streaming Test",
    'supermarket_table_rows{layer="bronze",pipeline="streaming_test"}',
    16, 5
)

add_panel(
    "Silver Streaming Test",
    'supermarket_table_rows{layer="silver",pipeline="streaming_test"}',
    0, 10
)

add_panel(
    "Etat Debezium - 1 actif",
    "supermarket_connector_status",
    8, 10
)

add_panel(
    "Base Airflow - 1 disponible",
    "supermarket_airflow_database_up",
    16, 10
)

add_panel(
    "Regles Batch reussies",
    'supermarket_quality_passed{pipeline="batch"}',
    0, 15
)

add_panel(
    "Regles CDC Test reussies",
    'supermarket_quality_passed{pipeline="cdc_test"}',
    8, 15
)

add_panel(
    "Tables Delta disponibles",
    "sum(supermarket_table_available)",
    16, 15
)

add_panel(
    "Evolution des donnees Gold Test",
    'supermarket_table_rows{layer="gold",pipeline="reconciliation_test"}',
    0, 20, kind="timeseries"
)

add_panel(
    "Evolution qualite Batch",
    'supermarket_quality_percent{pipeline="batch"}',
    8, 20, "percent", "timeseries"
)

add_panel(
    "Evolution qualite CDC Test",
    'supermarket_quality_percent{pipeline="cdc_test"}',
    16, 20, "percent", "timeseries"
)

dashboard = {
    "id": None,
    "uid": "supermarket-bigdata",
    "title": "Supermarket Big Data - Monitoring",
    "description": "Safae Assal et Imane Mtal - EMSI",
    "tags": ["Big Data", "Spark", "CDC", "Delta Lake"],
    "schemaVersion": 39,
    "version": 1,
    "refresh": "15s",
    "timezone": "browser",
    "time": {
        "from": "now-15m",
        "to": "now"
    },
    "panels": panels
}

path = Path(
    "monitoring/grafana/provisioning/dashboards/json/supermarket.json"
)

path.write_text(
    json.dumps(dashboard, indent=2),
    encoding="utf-8"
)

print("DASHBOARD GRAFANA CREE")
print("Nombre de panneaux :", len(panels))
print("Fichier :", path)
