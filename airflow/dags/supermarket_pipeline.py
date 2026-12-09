
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK = (
    "docker exec supermarket-spark spark-submit "
    "--driver-memory 1g "
    "--conf spark.jars.repositories="
    "https://repo.maven.apache.org/maven2 "
)

DELTA = "io.delta:delta-spark_2.13:4.0.0"

SCRIPTS = "/home/jovyan/work/scripts/"


def spark_command(script):
    return (
        SPARK
        + "--packages "
        + DELTA
        + " "
        + SCRIPTS
        + script
    )


default_args = {
    "owner": "Imane Mtal",
    "retries": 1,
    "retry_delay": timedelta(minutes=1)
}


# ======================================
# DAG 1 : PIPELINE BATCH
# ======================================

with DAG(
    dag_id="supermarket_pipeline",
    description="Pipeline Big Data Batch",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["BigData", "Batch", "Imane"]
) as batch_dag:

    bronze_batch = BashOperator(
        task_id="bronze_batch",
        bash_command=spark_command("bronze_batch.py")
    )

    quality_batch = BashOperator(
        task_id="quality_batch",
        bash_command=spark_command("data_quality.py")
    )

    silver_batch = BashOperator(
        task_id="silver_batch",
        bash_command=spark_command("silver_batch.py")
    )

    bronze_batch >> quality_batch >> silver_batch


# ======================================
# DAG 2 : PIPELINE CDC
# ======================================

with DAG(
    dag_id="supermarket_cdc_pipeline",
    description="Pipeline Big Data CDC",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["BigData", "CDC", "Imane"]
) as cdc_dag:

    quality_cdc = BashOperator(
        task_id="quality_cdc",
        bash_command=spark_command("data_quality_cdc.py")
    )

    silver_streaming = BashOperator(
        task_id="silver_streaming",
        bash_command=spark_command("silver_streaming.py")
    )

    quality_cdc >> silver_streaming
