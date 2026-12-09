
import sqlite3
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer

DATABASE = "/opt/airflow/airflow.db"

DAGS = [
    "supermarket_pipeline",
    "supermarket_cdc_pipeline", "supermarket_final_pipeline"
]


def collect_metrics():

    lines = []

    with closing(sqlite3.connect(
        f"file:{DATABASE}?mode=ro",
        uri=True,
        timeout=3
    )) as conn:

        for dag_id in DAGS:

            label = f'dag_id="{dag_id}"'

            rows = conn.execute(
                """
                SELECT state, COUNT(*)
                FROM dag_run
                WHERE dag_id = ?
                GROUP BY state
                """,
                (dag_id,)
            ).fetchall()

            counts = dict(rows)

            for state in [
                "success", "failed", "running", "queued"
            ]:
                value = counts.get(state, 0)

                lines.append(
                    f'supermarket_airflow_runs'
                    f'{{{label},state="{state}"}} {value}'
                )

            total = sum(counts.values())
            success = counts.get("success", 0)
            failed = counts.get("failed", 0)

            finished = success + failed

            rate = (
                success / finished * 100
                if finished else float("nan")
            )

            lines.append(
                f"supermarket_airflow_runs_total"
                f"{{{label}}} {total}"
            )

            lines.append(
                f"supermarket_airflow_success_percent"
                f"{{{label}}} {rate}"
            )

            last = conn.execute(
                """
                SELECT run_id,
                       (julianday(end_date)
                       - julianday(start_date)) * 86400
                FROM dag_run
                WHERE dag_id = ?
                  AND state IN ('success', 'failed')
                  AND start_date IS NOT NULL
                  AND end_date IS NOT NULL
                ORDER BY end_date DESC
                LIMIT 1
                """,
                (dag_id,)
            ).fetchone()

            if last:

                run_id, duration = last

                lines.append(
                    f"supermarket_airflow_last_duration_seconds"
                    f"{{{label}}} {round(duration, 2)}"
                )

                tasks = conn.execute(
                    """
                    SELECT COUNT(*)
                    FROM task_instance
                    WHERE dag_id = ?
                      AND run_id = ?
                      AND state = 'success'
                    """,
                    (dag_id, run_id)
                ).fetchone()[0]

                lines.append(
                    f"supermarket_airflow_last_success_tasks"
                    f"{{{label}}} {tasks}"
                )

    lines.append("supermarket_airflow_database_up 1")

    return "\n".join(lines) + "\n"


class MetricsHandler(BaseHTTPRequestHandler):

    def do_GET(self):

        if self.path != "/metrics":
            self.send_error(404)
            return

        try:
            content = collect_metrics()

        except Exception as e:
            print("Erreur Airflow :", e, flush=True)
            content = "supermarket_airflow_database_up 0\n"

        self.send_response(200)

        self.send_header(
            "Content-Type",
            "text/plain; version=0.0.4"
        )

        self.end_headers()
        self.wfile.write(content.encode("utf-8"))


if __name__ == "__main__":

    print("MONITORING DES TROIS DAGS AIRFLOW", flush=True)

    HTTPServer(
        ("0.0.0.0", 8001),
        MetricsHandler
    ).serve_forever()

