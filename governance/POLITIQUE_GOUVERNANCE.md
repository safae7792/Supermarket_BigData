# Politique de gouvernance des données

## Projet Supermarket Big Data

- Étudiantes : Safae Assal et Imane Mtal
- Établissement : EMSI
- Classe : 5AIDM
- Année universitaire : 2026/2027

## 1. Classification des données

Le projet utilise des données commerciales synthétiques
représentant les ventes d'un supermarché.

Les données contiennent les produits, les quantités,
les prix, les magasins et les modes de paiement.

Aucune donnée personnelle réelle de client
n'est prévue dans le dataset.

## 2. Architecture et cycle de vie

- Bronze : conservation des données brutes.
- Silver : validation, nettoyage et déduplication.
- Gold : réconciliation, analyse et Machine Learning.

Les données originales et les données de test CDC
sont conservées dans des tables distinctes.

## 3. Qualité des données

Great Expectations permet de contrôler les données
avant leur intégration dans la couche Silver.

Résultats des validations :

- Batch : 19/19 contrôles réussis.
- CDC Test : 11/11 contrôles réussis.
- Taux de réussite : 100 % pour ces deux rapports.

## 4. Sécurité des accès

Les huit ports Docker publiés sont limités
à l'adresse locale 127.0.0.1.

Les interfaces Streamlit, Grafana et Prometheus
ont été testées dans un environnement local.

Le mot de passe administrateur par défaut de Grafana
a été remplacé.

Les accès Airflow et MLflow doivent être vérifiés
pendant les tests finaux.

## 5. Gestion des secrets

Les identifiants MySQL et Debezium sont externalisés
dans un fichier local .env.

Le fichier .env.example fournit un modèle
de configuration sans mot de passe réel.

Le fichier .gitignore exclut les secrets,
les sauvegardes locales et les données volumineuses.

Les fichiers contenant des secrets doivent également
être exclus des archives de livraison.

La validation des connexions avec cette nouvelle
configuration reste prévue pendant les tests finaux.

## 6. Traçabilité

La traçabilité repose sur :

- Les journaux Delta Lake.
- Les rapports Great Expectations.
- Les historiques Airflow.
- Les expérimentations MLflow.
- Les rapports d'audit de gouvernance.
- Les métriques Prometheus et Grafana.

## 7. Monitoring

Le monitoring repose sur Prometheus et Grafana.

Huit tables Delta Lake sont surveillées.

Prometheus collecte les métriques toutes les
15 secondes.

Le dashboard Grafana contient 15 panneaux
de supervision.

La supervision des services Airflow et Debezium
en activité reste à valider.

## 8. Politique de conservation proposée

- Bronze : 90 jours.
- Silver : 1 an.
- Gold : 3 ans.
- Journaux techniques : 30 jours.

Ces durées constituent des recommandations.
La suppression automatique n'est pas activée.

## 9. Résultats de l'audit de gouvernance

L'audit du projet commun a obtenu :

- 26 fichiers CSV audités.
- 13 fichiers originaux et 13 fichiers de test.
- 0 nom de colonne sensible détecté.
- 5 rapports de traçabilité présents.
- 8 répertoires de journaux Delta présents.
- 6/6 contrôles réussis.
- Statut global : success.

Le rapport est disponible dans :

governance/reports/governance_final_audit.json

## 10. Protection des données personnelles

Les principes retenus sont :

- Minimisation des données.
- Limitation des finalités.
- Protection des accès.
- Limitation de la conservation.
- Traçabilité des traitements.

L'audit porte sur les noms des colonnes.
Il ne garantit pas l'absence de données sensibles
dans toutes les valeurs.

Il ne constitue pas une certification RGPD.

## 11. Limites et recommandations

Avant un déploiement en production :

- Renforcer l'authentification des services.
- Appliquer des droits d'accès par rôle.
- Activer le chiffrement des communications.
- Renouveler les mots de passe de développement.
- Limiter les privilèges liés au socket Docker.
- Automatiser la politique de conservation.
- Effectuer un audit de sécurité approfondi.

## 12. Conclusion

Le projet intègre des mesures de qualité,
de sécurité, de gouvernance, de monitoring
et de traçabilité adaptées à un prototype
Big Data pédagogique.

Les validations finales d'intégration restent
nécessaires avant la livraison du projet commun.
