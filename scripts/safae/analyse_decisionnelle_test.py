
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Safae_Analyse_Decisionnelle_Test")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

BASE = "/home/jovyan/work/lakehouse/gold"

gold = spark.read.format("delta").load(
    BASE + "/ventes_gold_test"
)

gold.createOrReplaceTempView("ventes")

# 1. Indicateurs globaux
kpi = spark.sql("""
    SELECT
        SUM(montant_total) AS chiffre_affaires,
        COUNT(*) AS nombre_transactions,
        SUM(quantite) AS quantite_totale,
        ROUND(AVG(montant_total), 2)
            AS montant_moyen_transaction,
        COUNT(DISTINCT produit_id) AS nombre_produits,
        COUNT(DISTINCT magasin_id) AS nombre_magasins
    FROM ventes
""")

# 2. Evolution mensuelle
mensuel = spark.sql("""
    SELECT
        annee,
        mois,
        SUM(montant_total) AS chiffre_affaires,
        SUM(quantite) AS quantite_vendue,
        COUNT(*) AS nombre_transactions
    FROM ventes
    GROUP BY annee, mois
    ORDER BY annee, mois
""")

# 3. Performance des produits
produits = spark.sql("""
    SELECT
        produit,
        categorie,
        SUM(montant_total) AS chiffre_affaires,
        SUM(quantite) AS quantite_vendue,
        COUNT(*) AS nombre_transactions
    FROM ventes
    GROUP BY produit, categorie
    ORDER BY chiffre_affaires DESC
""")

# 4. Performance des magasins
magasins = spark.sql("""
    SELECT
        magasin_id,
        SUM(montant_total) AS chiffre_affaires,
        COUNT(*) AS nombre_transactions,
        SUM(quantite) AS quantite_vendue
    FROM ventes
    GROUP BY magasin_id
    ORDER BY chiffre_affaires DESC
""")

# 5. Modes de paiement
paiements = spark.sql("""
    SELECT
        mode_paiement,
        COUNT(*) AS nombre_transactions,
        SUM(montant_total) AS chiffre_affaires
    FROM ventes
    GROUP BY mode_paiement
    ORDER BY nombre_transactions DESC
""")

# 6. Analyse des heures de vente
heures = spark.sql("""
    SELECT
        heure,
        COUNT(*) AS nombre_transactions,
        SUM(montant_total) AS chiffre_affaires
    FROM ventes
    GROUP BY heure
    ORDER BY heure
""")

# 7. Performance des categories
categories = spark.sql("""
    SELECT
        categorie,
        SUM(montant_total) AS chiffre_affaires,
        SUM(quantite) AS quantite_vendue,
        COUNT(*) AS nombre_transactions
    FROM ventes
    GROUP BY categorie
    ORDER BY chiffre_affaires DESC
""")

# 8. Sauvegarde des tables decisionnelles
tables = {
    "kpi_global": kpi,
    "ca_mensuel": mensuel,
    "performance_produits": produits,
    "performance_magasins": magasins,
    "analyse_paiements": paiements,
    "analyse_heures": heures,
    "performance_categories": categories
}

for nom, df in tables.items():
    df.write.format("delta").mode("overwrite").save(
        BASE + "/analytics_test/" + nom
    )
    print("Table creee :", nom)

# 9. Affichage des resultats
print("\n===== ANALYSE DECISIONNELLE - SAFAE ASSAL =====")

print("\n===== KPI GLOBAUX =====")
kpi.show(truncate=False)

print("\n===== EVOLUTION MENSUELLE =====")
mensuel.show(30, truncate=False)

print("\n===== TOP 5 PRODUITS =====")
produits.show(5, truncate=False)

print("\n===== PERFORMANCE MAGASINS =====")
magasins.show(truncate=False)

print("\n===== MODES DE PAIEMENT =====")
paiements.show(truncate=False)

print("\n===== TOP 5 HEURES DE FORTE ACTIVITE =====")
heures.orderBy(
    F.col("nombre_transactions").desc()
).show(5)

print("\n===== PERFORMANCE CATEGORIES =====")
categories.show(truncate=False)

# 10. Tests de coherence
ca_global = kpi.first()["chiffre_affaires"]

for nom, df in tables.items():
    ca_table = df.agg(
        F.sum("chiffre_affaires")
    ).first()[0]

    assert ca_table == ca_global, (
        "Erreur de coherence : " + nom
    )

    print("TEST COHERENCE", nom, ": OK")

print("\nNombre de tables decisionnelles :", len(tables))

print("\nANALYSE DECISIONNELLE TERMINEE AVEC SUCCES")

spark.stop()

