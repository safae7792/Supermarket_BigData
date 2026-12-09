# Catalogue de metadonnees

Projet : Supermarket Big Data
Responsables : Safae Assal et Imane Mtal
Etablissement : EMSI - 5AIDM

## Sources de donnees
- Batch : CSV historique des ventes.
- CDC : MySQL, Debezium et Kafka.

## Lineage des donnees
- CSV -> Bronze Batch -> Silver Batch.
- MySQL -> Debezium -> Kafka -> Bronze CDC.
- Bronze CDC -> Great Expectations -> Silver CDC.
- Silver Batch + Silver CDC -> Gold.
- Gold -> Cube OLAP -> Analyse decisionnelle.
- Donnees historiques Gold -> Machine Learning.
- Resultats analytiques et ML -> Streamlit.

## Gouvernance
- Format de stockage : Delta Lake.
- Orchestration : Apache Airflow.
- Monitoring : Prometheus et Grafana.
- Controle qualite : Great Expectations.
- Donnees synthetiques de demonstration.
- Acces et conservation : voir politique de gouvernance.

## Inventaire des tables

### bronze/ventes_batch

- Emplacement : lakehouse/bronze/ventes_batch
- Format : Delta Lake
- Nombre de colonnes : 14

| Colonne | Type | Nullable |
|---|---|---|
| transaction_id | string | Oui |
| date_vente | string | Oui |
| heure_vente | string | Oui |
| produit_id | string | Oui |
| produit | string | Oui |
| categorie | string | Oui |
| quantite | string | Oui |
| prix_unitaire | string | Oui |
| remise | string | Oui |
| magasin_id | string | Oui |
| mode_paiement | string | Oui |
| montant_total | string | Oui |
| date_ingestion | timestamp | Oui |
| source | string | Oui |

### bronze/ventes_streaming

- Emplacement : lakehouse/bronze/ventes_streaming
- Format : Delta Lake
- Nombre de colonnes : 8

| Colonne | Type | Nullable |
|---|---|---|
| key | string | Oui |
| value | string | Oui |
| topic | string | Oui |
| partition | integer | Oui |
| offset | long | Oui |
| timestamp | timestamp | Oui |
| date_ingestion | timestamp | Oui |
| source | string | Oui |

### bronze/ventes_streaming_test

- Emplacement : lakehouse/bronze/ventes_streaming_test
- Format : Delta Lake
- Nombre de colonnes : 8

| Colonne | Type | Nullable |
|---|---|---|
| key | string | Oui |
| value | string | Oui |
| topic | string | Oui |
| partition | integer | Oui |
| offset | long | Oui |
| timestamp | timestamp | Oui |
| date_ingestion | timestamp | Oui |
| source | string | Oui |

### gold/analyse_heures

- Emplacement : lakehouse/gold/analyse_heures
- Format : Delta Lake
- Nombre de colonnes : 3

| Colonne | Type | Nullable |
|---|---|---|
| heure | integer | Oui |
| nombre_transactions | long | Oui |
| chiffre_affaires | decimal(22,2) | Oui |

### gold/analyse_paiements

- Emplacement : lakehouse/gold/analyse_paiements
- Format : Delta Lake
- Nombre de colonnes : 3

| Colonne | Type | Nullable |
|---|---|---|
| mode_paiement | string | Oui |
| nombre_transactions | long | Oui |
| chiffre_affaires | decimal(22,2) | Oui |

### gold/analytics_test/analyse_heures

- Emplacement : lakehouse/gold/analytics_test/analyse_heures
- Format : Delta Lake
- Nombre de colonnes : 3

| Colonne | Type | Nullable |
|---|---|---|
| heure | integer | Oui |
| nombre_transactions | long | Oui |
| chiffre_affaires | decimal(22,2) | Oui |

### gold/analytics_test/analyse_paiements

- Emplacement : lakehouse/gold/analytics_test/analyse_paiements
- Format : Delta Lake
- Nombre de colonnes : 3

| Colonne | Type | Nullable |
|---|---|---|
| mode_paiement | string | Oui |
| nombre_transactions | long | Oui |
| chiffre_affaires | decimal(22,2) | Oui |

### gold/analytics_test/ca_mensuel

- Emplacement : lakehouse/gold/analytics_test/ca_mensuel
- Format : Delta Lake
- Nombre de colonnes : 5

| Colonne | Type | Nullable |
|---|---|---|
| annee | integer | Oui |
| mois | integer | Oui |
| chiffre_affaires | decimal(22,2) | Oui |
| quantite_vendue | long | Oui |
| nombre_transactions | long | Oui |

### gold/analytics_test/cube_ventes

- Emplacement : lakehouse/gold/analytics_test/cube_ventes
- Format : Delta Lake
- Nombre de colonnes : 9

| Colonne | Type | Nullable |
|---|---|---|
| annee | integer | Oui |
| mois | integer | Oui |
| categorie | string | Oui |
| magasin_id | string | Oui |
| niveau_agregation | long | Oui |
| chiffre_affaires | decimal(22,2) | Oui |
| quantite_vendue | long | Oui |
| nombre_transactions | long | Oui |
| montant_moyen | decimal(13,2) | Oui |

### gold/analytics_test/kpi_global

- Emplacement : lakehouse/gold/analytics_test/kpi_global
- Format : Delta Lake
- Nombre de colonnes : 6

| Colonne | Type | Nullable |
|---|---|---|
| chiffre_affaires | decimal(22,2) | Oui |
| nombre_transactions | long | Oui |
| quantite_totale | long | Oui |
| montant_moyen_transaction | decimal(13,2) | Oui |
| nombre_produits | long | Oui |
| nombre_magasins | long | Oui |

### gold/analytics_test/performance_categories

- Emplacement : lakehouse/gold/analytics_test/performance_categories
- Format : Delta Lake
- Nombre de colonnes : 4

| Colonne | Type | Nullable |
|---|---|---|
| categorie | string | Oui |
| chiffre_affaires | decimal(22,2) | Oui |
| quantite_vendue | long | Oui |
| nombre_transactions | long | Oui |

### gold/analytics_test/performance_magasins

- Emplacement : lakehouse/gold/analytics_test/performance_magasins
- Format : Delta Lake
- Nombre de colonnes : 4

| Colonne | Type | Nullable |
|---|---|---|
| magasin_id | string | Oui |
| chiffre_affaires | decimal(22,2) | Oui |
| nombre_transactions | long | Oui |
| quantite_vendue | long | Oui |

### gold/analytics_test/performance_produits

- Emplacement : lakehouse/gold/analytics_test/performance_produits
- Format : Delta Lake
- Nombre de colonnes : 5

| Colonne | Type | Nullable |
|---|---|---|
| produit | string | Oui |
| categorie | string | Oui |
| chiffre_affaires | decimal(22,2) | Oui |
| quantite_vendue | long | Oui |
| nombre_transactions | long | Oui |

### gold/ca_mensuel

- Emplacement : lakehouse/gold/ca_mensuel
- Format : Delta Lake
- Nombre de colonnes : 5

| Colonne | Type | Nullable |
|---|---|---|
| annee | integer | Oui |
| mois | integer | Oui |
| chiffre_affaires | decimal(22,2) | Oui |
| quantite_vendue | long | Oui |
| nombre_transactions | long | Oui |

### gold/cube_ventes

- Emplacement : lakehouse/gold/cube_ventes
- Format : Delta Lake
- Nombre de colonnes : 9

| Colonne | Type | Nullable |
|---|---|---|
| annee | integer | Oui |
| mois | integer | Oui |
| categorie | string | Oui |
| magasin_id | string | Oui |
| niveau_agregation | long | Oui |
| chiffre_affaires | decimal(22,2) | Oui |
| quantite_vendue | long | Oui |
| nombre_transactions | long | Oui |
| montant_moyen | decimal(13,2) | Oui |

### gold/kpi_global

- Emplacement : lakehouse/gold/kpi_global
- Format : Delta Lake
- Nombre de colonnes : 6

| Colonne | Type | Nullable |
|---|---|---|
| chiffre_affaires | decimal(22,2) | Oui |
| nombre_transactions | long | Oui |
| quantite_totale | long | Oui |
| montant_moyen_transaction | decimal(13,2) | Oui |
| nombre_produits | long | Oui |
| nombre_magasins | long | Oui |

### gold/ml_features

- Emplacement : lakehouse/gold/ml_features
- Format : Delta Lake
- Nombre de colonnes : 15

| Colonne | Type | Nullable |
|---|---|---|
| date_vente | date | Oui |
| produit_id | string | Oui |
| magasin_id | string | Oui |
| label | double | Oui |
| mois | integer | Oui |
| jour | integer | Oui |
| jour_semaine | integer | Oui |
| semaine | integer | Oui |
| trimestre | integer | Oui |
| weekend | integer | Oui |
| lag_1 | double | Oui |
| lag_7 | double | Oui |
| lag_14 | double | Oui |
| moyenne_7j | double | Oui |
| moyenne_14j | double | Oui |

### gold/ml_model_comparison

- Emplacement : lakehouse/gold/ml_model_comparison
- Format : Delta Lake
- Nombre de colonnes : 5

| Colonne | Type | Nullable |
|---|---|---|
| dataset | string | Oui |
| mae | double | Oui |
| model | string | Oui |
| r2 | double | Oui |
| rmse | double | Oui |

### gold/ml_predictions_test

- Emplacement : lakehouse/gold/ml_predictions_test
- Format : Delta Lake
- Nombre de colonnes : 6

| Colonne | Type | Nullable |
|---|---|---|
| date_vente | date | Oui |
| produit_id | string | Oui |
| magasin_id | string | Oui |
| quantite_reelle | double | Oui |
| quantite_predite | double | Oui |
| erreur_absolue | double | Oui |

### gold/ml_test

- Emplacement : lakehouse/gold/ml_test
- Format : Delta Lake
- Nombre de colonnes : 15

| Colonne | Type | Nullable |
|---|---|---|
| date_vente | date | Oui |
| produit_id | string | Oui |
| magasin_id | string | Oui |
| label | double | Oui |
| mois | integer | Oui |
| jour | integer | Oui |
| jour_semaine | integer | Oui |
| semaine | integer | Oui |
| trimestre | integer | Oui |
| weekend | integer | Oui |
| lag_1 | double | Oui |
| lag_7 | double | Oui |
| lag_14 | double | Oui |
| moyenne_7j | double | Oui |
| moyenne_14j | double | Oui |

### gold/ml_train

- Emplacement : lakehouse/gold/ml_train
- Format : Delta Lake
- Nombre de colonnes : 15

| Colonne | Type | Nullable |
|---|---|---|
| date_vente | date | Oui |
| produit_id | string | Oui |
| magasin_id | string | Oui |
| label | double | Oui |
| mois | integer | Oui |
| jour | integer | Oui |
| jour_semaine | integer | Oui |
| semaine | integer | Oui |
| trimestre | integer | Oui |
| weekend | integer | Oui |
| lag_1 | double | Oui |
| lag_7 | double | Oui |
| lag_14 | double | Oui |
| moyenne_7j | double | Oui |
| moyenne_14j | double | Oui |

### gold/ml_validation

- Emplacement : lakehouse/gold/ml_validation
- Format : Delta Lake
- Nombre de colonnes : 15

| Colonne | Type | Nullable |
|---|---|---|
| date_vente | date | Oui |
| produit_id | string | Oui |
| magasin_id | string | Oui |
| label | double | Oui |
| mois | integer | Oui |
| jour | integer | Oui |
| jour_semaine | integer | Oui |
| semaine | integer | Oui |
| trimestre | integer | Oui |
| weekend | integer | Oui |
| lag_1 | double | Oui |
| lag_7 | double | Oui |
| lag_14 | double | Oui |
| moyenne_7j | double | Oui |
| moyenne_14j | double | Oui |

### gold/performance_categories

- Emplacement : lakehouse/gold/performance_categories
- Format : Delta Lake
- Nombre de colonnes : 4

| Colonne | Type | Nullable |
|---|---|---|
| categorie | string | Oui |
| chiffre_affaires | decimal(22,2) | Oui |
| quantite_vendue | long | Oui |
| nombre_transactions | long | Oui |

### gold/performance_magasins

- Emplacement : lakehouse/gold/performance_magasins
- Format : Delta Lake
- Nombre de colonnes : 4

| Colonne | Type | Nullable |
|---|---|---|
| magasin_id | string | Oui |
| chiffre_affaires | decimal(22,2) | Oui |
| nombre_transactions | long | Oui |
| quantite_vendue | long | Oui |

### gold/performance_produits

- Emplacement : lakehouse/gold/performance_produits
- Format : Delta Lake
- Nombre de colonnes : 5

| Colonne | Type | Nullable |
|---|---|---|
| produit | string | Oui |
| categorie | string | Oui |
| chiffre_affaires | decimal(22,2) | Oui |
| quantite_vendue | long | Oui |
| nombre_transactions | long | Oui |

### gold/predictions_ventes

- Emplacement : lakehouse/gold/predictions_ventes
- Format : Delta Lake
- Nombre de colonnes : 9

| Colonne | Type | Nullable |
|---|---|---|
| date_vente | date | Oui |
| produit_id | string | Oui |
| produit | string | Oui |
| categorie | string | Oui |
| magasin_id | string | Oui |
| quantite_predite | integer | Oui |
| stock_securite | integer | Oui |
| stock_recommande | integer | Oui |
| modele | string | Oui |

### gold/recommandations_stocks

- Emplacement : lakehouse/gold/recommandations_stocks
- Format : Delta Lake
- Nombre de colonnes : 5

| Colonne | Type | Nullable |
|---|---|---|
| date_vente | date | Oui |
| magasin_id | string | Oui |
| ventes_prevues | long | Oui |
| stock_securite_total | long | Oui |
| stock_recommande_total | long | Oui |

### gold/ventes_gold

- Emplacement : lakehouse/gold/ventes_gold
- Format : Delta Lake
- Nombre de colonnes : 22

| Colonne | Type | Nullable |
|---|---|---|
| transaction_id | long | Oui |
| date_vente | date | Oui |
| heure_vente | string | Oui |
| produit_id | string | Oui |
| produit | string | Oui |
| categorie | string | Oui |
| quantite | integer | Oui |
| prix_unitaire | decimal(10,2) | Oui |
| remise | integer | Oui |
| magasin_id | string | Oui |
| mode_paiement | string | Oui |
| montant_total | decimal(12,2) | Oui |
| date_ingestion | timestamp | Oui |
| source | string | Oui |
| timestamp_vente | timestamp | Oui |
| date_traitement | timestamp | Oui |
| annee | integer | Oui |
| mois | integer | Oui |
| trimestre | integer | Oui |
| jour | integer | Oui |
| heure | integer | Oui |
| date_gold | timestamp | Oui |

### gold/ventes_gold_test

- Emplacement : lakehouse/gold/ventes_gold_test
- Format : Delta Lake
- Nombre de colonnes : 22

| Colonne | Type | Nullable |
|---|---|---|
| transaction_id | long | Oui |
| date_vente | date | Oui |
| heure_vente | string | Oui |
| produit_id | string | Oui |
| produit | string | Oui |
| categorie | string | Oui |
| quantite | integer | Oui |
| prix_unitaire | decimal(10,2) | Oui |
| remise | integer | Oui |
| magasin_id | string | Oui |
| mode_paiement | string | Oui |
| montant_total | decimal(12,2) | Oui |
| date_ingestion | timestamp | Oui |
| source | string | Oui |
| timestamp_vente | timestamp | Oui |
| date_traitement | timestamp | Oui |
| annee | integer | Oui |
| mois | integer | Oui |
| trimestre | integer | Oui |
| jour | integer | Oui |
| heure | integer | Oui |
| date_gold | timestamp | Oui |

### silver/ventes_batch

- Emplacement : lakehouse/silver/ventes_batch
- Format : Delta Lake
- Nombre de colonnes : 16

| Colonne | Type | Nullable |
|---|---|---|
| transaction_id | long | Oui |
| date_vente | date | Oui |
| heure_vente | string | Oui |
| produit_id | string | Oui |
| produit | string | Oui |
| categorie | string | Oui |
| quantite | integer | Oui |
| prix_unitaire | decimal(10,2) | Oui |
| remise | integer | Oui |
| magasin_id | string | Oui |
| mode_paiement | string | Oui |
| montant_total | decimal(12,2) | Oui |
| date_ingestion | timestamp | Oui |
| source | string | Oui |
| timestamp_vente | timestamp | Oui |
| date_traitement | timestamp | Oui |

### silver/ventes_streaming

- Emplacement : lakehouse/silver/ventes_streaming
- Format : Delta Lake
- Nombre de colonnes : 16

| Colonne | Type | Nullable |
|---|---|---|
| transaction_id | long | Oui |
| date_vente | date | Oui |
| heure_vente | string | Oui |
| produit_id | string | Oui |
| produit | string | Oui |
| categorie | string | Oui |
| quantite | integer | Oui |
| prix_unitaire | decimal(10,2) | Oui |
| remise | integer | Oui |
| magasin_id | string | Oui |
| mode_paiement | string | Oui |
| montant_total | decimal(12,2) | Oui |
| date_ingestion | timestamp | Oui |
| source | string | Oui |
| timestamp_vente | timestamp | Oui |
| date_traitement | timestamp | Oui |

### silver/ventes_streaming_test

- Emplacement : lakehouse/silver/ventes_streaming_test
- Format : Delta Lake
- Nombre de colonnes : 16

| Colonne | Type | Nullable |
|---|---|---|
| transaction_id | long | Oui |
| date_vente | date | Oui |
| heure_vente | string | Oui |
| produit_id | string | Oui |
| produit | string | Oui |
| categorie | string | Oui |
| quantite | integer | Oui |
| prix_unitaire | decimal(10,2) | Oui |
| remise | integer | Oui |
| magasin_id | string | Oui |
| mode_paiement | string | Oui |
| montant_total | decimal(12,2) | Oui |
| date_ingestion | timestamp | Oui |
| source | string | Oui |
| timestamp_vente | timestamp | Oui |
| date_traitement | timestamp | Oui |
