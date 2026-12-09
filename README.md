# Supermarket Big Data

## Analyse, prediction et optimisation des ventes d'un supermarche a l'aide du Big Data et de l'informatique decisionnelle

### Auteurs

- Safae Assal
- Imane Mtal

### Formation

- Ecole Marocaine des Sciences de l'Ingenieur (EMSI)
- 5eme annee AIDM
- Annee universitaire 2026-2027

## 1. Presentation du projet

Ce projet propose une solution Big Data permettant de collecter,
traiter, analyser et predire les ventes d'un supermarche afin
d'ameliorer la prise de decision et la gestion des stocks.

La solution combine le traitement Batch, le Change Data Capture
(CDC), le Machine Learning et l'informatique decisionnelle.

## 2. Objectifs

- Traiter un million de transactions historiques.
- Capturer les nouvelles ventes depuis MySQL.
- Garantir la qualite et la coherence des donnees.
- Construire un Lakehouse Delta Lake.
- Analyser les performances commerciales.
- Predire les quantites vendues.
- Proposer des recommandations de stocks.
- Automatiser les traitements avec Apache Airflow.
- Superviser les composants avec Grafana et Prometheus.

## 3. Architecture

Architecture Lambda combinee a une architecture medaillon.

    CSV historique --> Spark Batch --> Bronze Batch
                                         |
    MySQL --> Debezium --> Kafka --> Bronze CDC
                                         |
                                Great Expectations
                                         |
                                       Silver
                                         |
                              Reconciliation Gold
                                         |
                        +----------------+----------------+
                        |                |                |
                     Cube OLAP     Machine Learning    Monitoring
                        |                |                |
                    Streamlit          MLflow          Grafana

Apache Airflow orchestre les traitements du pipeline final.

## 4. Technologies utilisees

| Technologie | Utilisation |
|---|---|
| Python | Developpement |
| MySQL | Source transactionnelle |
| Apache Kafka | Transport des evenements |
| Debezium | Change Data Capture |
| Apache Spark 4.0.0 | Traitement Big Data |
| Delta Lake 4.0.0 | Stockage Lakehouse |
| Great Expectations | Qualite des donnees |
| Spark SQL | Analyse decisionnelle et OLAP |
| Spark MLlib | Machine Learning |
| Apache Airflow | Orchestration |
| MLflow | Suivi des experimentations |
| Streamlit | Dashboard decisionnel |
| Prometheus | Collecte des metriques |
| Grafana | Monitoring |
| Docker Compose | Deploiement des services |

## 5. Organisation du projet

    Supermarket_BigData/
    |-- airflow/
    |-- config/
    |-- dashboard/
    |-- dashboard_test/
    |-- docs/
    |-- governance/
    |-- monitoring/
    |-- scripts/
    |-- docker-compose.yml
    |-- docker-compose.override.yml
    |-- requirements.txt
    |-- requirements_spark.txt
    |-- .env.example
    |-- .gitignore
    |-- README.md

Les donnees volumineuses, les modeles entraines, les secrets
et les fichiers generes localement sont exclus de Git.

## 6. Pipeline final

Le DAG de reference est :

    airflow/dags/supermarket_final_pipeline.py

Il contient 16 taches :

1. Ingestion Bronze Batch
2. Controle qualite Batch
3. Traitement Silver Batch
4. Ingestion Bronze CDC
5. Controle qualite CDC
6. Traitement Silver Streaming
7. Reconciliation Gold
8. Cube OLAP
9. Analyse decisionnelle
10. Feature Engineering
11. Entrainement des modeles
12. Evaluation des modeles
13. Suivi MLflow
14. Prediction des ventes
15. Export du dashboard
16. Audit de gouvernance

Le dashboard final utilise pour la demonstration est :

    dashboard_test/app.py

Les suffixes test et live correspondent aux versions
utilisees lors de l'integration et de la validation finale.

## 7. Machine Learning

Les approches comparees sont :

- Baseline
- Regression lineaire
- Random Forest
- Gradient Boosted Trees

Les metriques utilisees sont MAE, RMSE et R2.

La regression lineaire a ete retenue sur la base
des resultats de validation.

Les recommandations de stocks constituent une aide
a la decision basee sur les predictions et un stock
de securite estime.

## 8. Resultats obtenus

| Indicateur | Resultat |
|---|---|
| Transactions historiques | 1 000 000 |
| Transactions Gold finales | 1 000 002 |
| Chiffre d'affaires | 50 765 787,56 DH |
| Quantite totale vendue | 3 424 595 |
| Produits | 15 |
| Magasins | 3 |
| Qualite Batch | 19/19 |
| Qualite CDC | 11/11 |
| Tests de reconciliation | 7/7 |
| Doublons Gold | 0 |
| Taches Airflow reussies | 16/16 |
| Experimentations MLflow | 4/4 |
| Tables documentees | 32/32 |

## 9. Prerequis

- Git
- Python 3.11 pour l'environnement local
- Docker Desktop
- Docker Compose
- WSL2 sous Windows
- Memoire et espace disque suffisants

## 10. Preparation et execution

### Configuration

Copier le fichier .env.example vers .env.

    Copy-Item .env.example .env

Renseigner localement les variables confidentielles
necessaires aux services MySQL et Debezium.

### Generation des donnees

    python scripts/generate_data.py

### Services Docker

    docker compose config --quiet

Les images Docker necessaires doivent etre disponibles
localement avant le demarrage des services.

Le script scripts/install_spark_dependencies.ps1 permet
de preparer les dependances Python du conteneur Spark.

Le script scripts/safae/register_connector.py permet
de configurer le connecteur Debezium.

### Orchestration

Le pipeline final est execute depuis Airflow.

    http://localhost:8080

Sur un ordinateur disposant de peu de RAM, les services
peuvent etre demarres progressivement selon les besoins
des traitements.

### Dashboard decisionnel

Apres installation des dependances Python et generation
des fichiers analytiques :

    python -m streamlit run dashboard_test/app.py

### Monitoring

    http://localhost:3000

## 11. Interfaces

| Interface | Adresse locale |
|---|---|
| Streamlit | http://localhost:8501 |
| Airflow | http://localhost:8080 |
| Grafana | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Kafka Connect | http://localhost:8083 |

## 12. Gouvernance et securite

- Catalogue documentaire de 32 tables Delta Lake.
- Documentation des schemas et de la tracabilite.
- Politique de gouvernance des donnees.
- Controle de la qualite.
- Externalisation des mots de passe.
- Utilisation de donnees synthetiques.
- Exclusion des secrets du depot Git.

Les documents sont disponibles dans le dossier governance.

## 13. Demonstration CDC

Une nouvelle transaction de 50 DH a ete inseree dans MySQL.

Elle a ete capturee par Debezium, transmise a Kafka,
integree dans Bronze et Silver, puis reconciliee dans Gold.

Apres actualisation des traitements analytiques,
le dashboard Streamlit a affiche :

- Une augmentation du chiffre d'affaires de 50 DH.
- Une transaction supplementaire.
- Deux unites vendues supplementaires.

Grafana a egalement detecte le changement d'etat
du connecteur Debezium.

## 14. Limites du prototype

- Donnees synthetiques.
- Ressources materielles limitees.
- Deploiement local non destine a la production.
- Actualisation par micro-lots et traitements declenches.
- Recommandations de stocks sans inventaire reel.
- Catalogue de metadonnees documentaire local.
- Reproductibilite depuis un depot neuf a confirmer.

## 15. Conclusion

Le projet illustre une chaine Big Data complete,
depuis l'ingestion des ventes jusqu'a l'analyse
decisionnelle et aux predictions.

Il constitue un prototype fonctionnel d'aide
a la decision pour la gestion d'un supermarche.
