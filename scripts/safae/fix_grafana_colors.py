import json
from pathlib import Path

path = Path(
    "monitoring/grafana/provisioning/dashboards/json/supermarket.json"
)

data = json.loads(path.read_text(encoding="utf-8"))

for panel in data["panels"]:

    defaults = panel["fieldConfig"]["defaults"]
    title = panel["title"].lower()

    if "qualite" in title:

        defaults["min"] = 0
        defaults["max"] = 100

        defaults["thresholds"] = {
            "mode": "absolute",
            "steps": [
                {"color": "red", "value": None},
                {"color": "orange", "value": 90},
                {"color": "green", "value": 100}
            ]
        }

    elif "etat debezium" in title or "base airflow" in title:

        defaults["thresholds"] = {
            "mode": "absolute",
            "steps": [
                {"color": "red", "value": None},
                {"color": "green", "value": 1}
            ]
        }

    else:

        defaults["thresholds"] = {
            "mode": "absolute",
            "steps": [
                {"color": "blue", "value": None}
            ]
        }

    defaults["color"] = {"mode": "thresholds"}

data["version"] = data.get("version", 1) + 1

path.write_text(
    json.dumps(data, indent=2),
    encoding="utf-8"
)

print("COULEURS GRAFANA CORRIGEES")
print("Nombre de panneaux :", len(data["panels"]))
