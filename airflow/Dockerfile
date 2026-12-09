
FROM docker:27-cli AS docker_cli

FROM apache/airflow:slim-2.10.5-python3.11

USER root

COPY --from=docker_cli /usr/local/bin/docker /usr/local/bin/docker

RUN python -m venv /opt/mlflow_env \
    && /opt/mlflow_env/bin/pip install --no-cache-dir \
    "mlflow==3.5.1" \
    "SQLAlchemy==2.0.44" \
    "pandas==2.2.3" \
    && /opt/mlflow_env/bin/pip check

USER airflow
