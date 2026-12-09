import json
import re
from pathlib import Path

root = Path.cwd()

compose_path = root / "docker-compose.yml"
connector_path = root / "config/mysql-connector.json"

compose = compose_path.read_text(encoding="utf-8-sig")
connector = json.loads(
    connector_path.read_text(encoding="utf-8-sig")
)

secrets = {}

for key in ["MYSQL_ROOT_PASSWORD", "MYSQL_PASSWORD"]:

    pattern = rf"(?m)^(\s*{key}:\s*)([^\r\n]+)$"

    match = re.search(pattern, compose)

    if not match:
        raise SystemExit(f"Variable introuvable : {key}")

    value = match.group(2).strip().strip('"').strip("'")

    if value.startswith("${"):
        raise SystemExit("Configuration deja externalisee")

    secrets[key] = value

    compose = re.sub(
        pattern,
        lambda m: m.group(1) + '"${' + key + ':?Variable requise}"',
        compose,
        count=1
    )

secrets["DEBEZIUM_DB_PASSWORD"] = connector["config"]["database.password"]

env_path = root / ".env"

if env_path.exists():
    raise SystemExit("Le fichier .env existe deja")

for value in secrets.values():
    if any(c in value for c in ["'", "\n", "\r", "\\"]):
        raise SystemExit("Mot de passe necessitant un encodage particulier")

env_path.write_text(
    "\n".join(f"{key}='{value}'" for key, value in secrets.items()) + "\n",
    encoding="utf-8"
)

(root / ".env.example").write_text(
    "MYSQL_ROOT_PASSWORD=\n"
    "MYSQL_PASSWORD=\n"
    "DEBEZIUM_DB_PASSWORD=\n",
    encoding="utf-8"
)

connector["config"]["database.password"] = "${DEBEZIUM_DB_PASSWORD}"

compose_path.write_text(compose, encoding="utf-8")

connector_path.write_text(
    json.dumps(connector, indent=2),
    encoding="utf-8"
)

print("FICHIER .env CREE")
print("FICHIER .env.example CREE")
print("CONFIGURATION MYSQL SECURISEE")
print("CONFIGURATION DEBEZIUM SECURISEE")
print("3 VARIABLES EXTERNALISEES")
print("MOTS DE PASSE EXISTANTS CONSERVES")
