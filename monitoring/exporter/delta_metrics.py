import time
from pathlib import Path
from deltalake import DeltaTable
from prometheus_client import Gauge

BASE = Path("/home/jovyan/work/lakehouse")

table_rows = Gauge(
    "supermarket_table_rows",
    "Nombre de lignes dans les tables Delta",
    ["layer", "pipeline"]
)

table_available = Gauge(
    "supermarket_table_available",
    "Disponibilite des tables Delta",
    ["layer", "pipeline"]
)

table_version = Gauge(
    "supermarket_table_version",
    "Version des tables Delta",
    ["layer", "pipeline"]
)

TABLES = [
    ("bronze", "batch", "bronze/ventes_batch"),
    ("bronze", "streaming", "bronze/ventes_streaming"),
    ("silver", "batch", "silver/ventes_batch"),
    ("silver", "streaming", "silver/ventes_streaming"),
    ("gold", "reconciliation", "gold/ventes_gold"),
    ("bronze", "streaming_test", "bronze/ventes_streaming_test"),
    ("silver", "streaming_test", "silver/ventes_streaming_test"),
    ("gold", "reconciliation_test", "gold/ventes_gold_test")
]

last_collection = float("-inf")


def collect_delta():

    global last_collection

    if time.monotonic() - last_collection < 60:
        return

    for layer, pipeline, relative_path in TABLES:

        path = BASE / relative_path

        try:
            table = DeltaTable(str(path))

            count = (
                table.to_pyarrow_dataset()
                .count_rows()
            )

            table_rows.labels(layer, pipeline).set(count)

            table_version.labels(layer, pipeline).set(
                table.version()
            )

            table_available.labels(layer, pipeline).set(1)

            print(layer, pipeline, count, flush=True)

        except Exception as e:

            table_available.labels(layer, pipeline).set(0)

            table_rows.labels(layer, pipeline).set(float("nan"))

            table_version.labels(layer, pipeline).set(float("nan"))

            print("Erreur Delta :", path, e, flush=True)

    last_collection = time.monotonic()
