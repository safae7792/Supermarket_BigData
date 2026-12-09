import json
import urllib.request
import urllib.error
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

secrets = {}

for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():

    if "=" in line and not line.startswith("#"):

        key, value = line.split("=", 1)

        secrets[key.strip()] = value.strip().strip("'")

connector = json.loads(
    (ROOT / "config/mysql-connector.json").read_text(
        encoding="utf-8-sig"
    )
)

password = secrets["DEBEZIUM_DB_PASSWORD"]

if not password:
    raise SystemExit("Mot de passe Debezium absent")

connector["config"]["database.password"] = password

base_url = "http://127.0.0.1:8083/connectors"

name = connector["name"]

try:
    with urllib.request.urlopen(
        f"{base_url}/{name}",
        timeout=10
    ) as response:
        exists = response.status == 200

except urllib.error.HTTPError as error:
    if error.code == 404:
        exists = False
    else:
        raise SystemExit(f"Erreur HTTP : {error.code}")

url = f"{base_url}/{name}/config" if exists else base_url

payload = connector["config"] if exists else connector

request = urllib.request.Request(
    url,
    data=json.dumps(payload).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="PUT" if exists else "POST"
)

try:
    with urllib.request.urlopen(request, timeout=30) as response:
        print("CONNECTEUR CONFIGURE")
        print("HTTP :", response.status)

except urllib.error.HTTPError as error:
    raise SystemExit(f"Erreur HTTP : {error.code}")

print("AUCUN MOT DE PASSE AFFICHE")
