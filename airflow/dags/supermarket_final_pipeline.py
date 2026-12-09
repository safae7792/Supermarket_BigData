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

KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0"

SCRIPTS = "/home/jovyan/work/scripts/"

PYTHON_ML = "/opt/mlflow_env/bin/python"

PROJECT = "/opt/project"

default_args = {
    "owner": "Safae Assal et Imane Mtal",
    "retries": 1,
    "retry_delay": timedelta(minutes=1)
}

with DAG(
    dag_id="supermarket_final_pipeline",
    description="Pipeline complet Big Data, CDC et IA",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["BigData", "IA", "CDC", "Final"]
) as dag:

    def spark_task(task_id, script, kafka=False):

        packages = DELTA

        if kafka:
            packages += "," + KAFKA

        return BashOperator(
            task_id=task_id,
            bash_command=(
                SPARK
                + "--packages "
                + packages
                + " "
                + SCRIPTS
                + script
            ),
            execution_timeout=timedelta(minutes=30)
        )

    # =====================================
    # DATA ENGINEERING - IMANE
    # =====================================

    bronze_batch = spark_task(
        "bronze_batch",
        "bronze_batch.py"
    )

    quality_batch = spark_task(
        "quality_batch",
        "data_quality.py"
    )

    silver_batch = spark_task(
        "silver_batch",
        "silver_batch.py"
    )

    bronze_cdc = spark_task(
        "bronze_cdc",
        "bronze_streaming_test.py",
        kafka=True
    )

    quality_cdc = spark_task(
        "quality_cdc",
        "data_quality_cdc_test.py"
    )

    silver_streaming = spark_task(
        "silver_streaming",
        "silver_streaming_test.py"
    )

    # =====================================
    # DATA ET MACHINE LEARNING - SAFAE
    # =====================================

    gold = spark_task(
        "gold_reconciliation",
        "safae/gold_reconciliation_live.py"
    )

    cube = spark_task(
        "cube_olap",
        "safae/cube_analytique_test.py"
    )

    analyse = spark_task(
        "analyse_decisionnelle",
        "safae/analyse_decisionnelle_test.py"
    )

    features = spark_task(
        "feature_engineering",
        "safae/feature_engineering_live.py"
    )

    train = spark_task(
        "train_models",
        "safae/train_models.py"
    )

    evaluate = spark_task(
        "evaluate_models",
        "safae/evaluate_models.py"
    )

    tracking = BashOperator(
        task_id="mlflow_tracking",
        bash_command=(
            f"mkdir -p {PROJECT}/mlflow_airflow && "
            f"cd {PROJECT}/mlflow_airflow && "
            f"{PYTHON_ML} "
            f"{PROJECT}/scripts/safae/mlflow_tracking.py"
        ),
        execution_timeout=timedelta(minutes=15)
    )

    prediction = spark_task(
        "predict_sales",
        "safae/predict_sales_live.py"
    )

    export = spark_task(
        "export_dashboard",
        "safae/export_dashboard_test.py"
    )

    governance = BashOperator(
        task_id="audit_governance",
        bash_command=(
            f"cd {PROJECT} && "
            f"{PYTHON_ML} "
            f"{PROJECT}/scripts/safae/audit_governance_final.py"
        ),
        execution_timeout=timedelta(minutes=10)
    )

    # =====================================
    # ORDRE D'EXECUTION
    # =====================================

    bronze_batch >> quality_batch >> silver_batch

    silver_batch >> bronze_cdc

    bronze_cdc >> quality_cdc >> silver_streaming

    silver_streaming >> gold >> cube >> analyse

    analyse >> features >> train >> evaluate

    evaluate >> tracking >> prediction

    prediction >> export >> governance
