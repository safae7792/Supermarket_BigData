FROM python:3.13-slim

RUN pip install --no-cache-dir \
    prometheus-client \
    deltalake==1.7.0 \
    pyarrow

WORKDIR /app

COPY metrics_exporter.py .
COPY delta_metrics.py .
COPY airflow_metrics.py .

ENV PYTHONUNBUFFERED=1