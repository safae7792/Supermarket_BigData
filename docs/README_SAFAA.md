
# Supermarket Big Data

## Partie Imane Mtal — Data Engineering

### Technologies utilisees

- Docker Compose
- MySQL
- Apache Kafka
- Debezium
- Apache Spark 4.0.0
- Delta Lake
- Great Expectations
- Apache Airflow
- Prometheus
- Grafana

### Donnees disponibles

Silver Batch :
lakehouse/silver/ventes_batch

Silver Streaming :
lakehouse/silver/ventes_streaming

### Resultats observes

- 1 000 000 transactions historiques
- 11 evenements CDC
- 7 transactions CDC actives
- 16 colonnes dans les tables Silver
- 19 regles qualite Batch reussies
- 11 regles qualite CDC reussies
- Qualite des donnees : 100 %

### Orchestration

- supermarket_pipeline : toutes les heures
- supermarket_cdc_pipeline : toutes les 10 minutes

### Interfaces

- Airflow : http://localhost:8080
- Grafana : http://localhost:3000
- Prometheus : http://localhost:9090
- Jupyter : http://localhost:8889
- Kafka UI : http://localhost:8090

### Partie Safaa Assal

- Couche Gold
- Reconciliation Batch et Streaming
- Spark SQL et cube analytique
- Feature Engineering
- Spark MLlib
- Prediction des ventes
- MLflow
- Dashboard Superset
- Gouvernance et RGPD

### Integration commune

- Raccordement Gold et ML a Airflow
- Tests de bout en bout
- Demonstration finale
