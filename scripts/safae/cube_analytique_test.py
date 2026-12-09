
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Safae_Cube_Analytique_Test")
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

# 1. Lecture de Gold
gold = spark.read.format("delta").load(
    BASE + "/ventes_gold_test"
)

# 2. Creation de la vue SQL
gold.createOrReplaceTempView("ventes")

# 3. Construction du cube OLAP
cube = spark.sql("""
    SELECT
        annee,
        mois,
        categorie,
        magasin_id,
        GROUPING_ID(
            annee, mois, categorie, magasin_id
        ) AS niveau_agregation,
        SUM(montant_total) AS chiffre_affaires,
        SUM(quantite) AS quantite_vendue,
        COUNT(*) AS nombre_transactions,
        ROUND(AVG(montant_total), 2)
            AS montant_moyen
    FROM ventes
    GROUP BY CUBE(
        annee, mois, categorie, magasin_id
    )
""")

# 4. Sauvegarde du cube dans Delta Lake
cube.write.format("delta").mode("overwrite").save(
    BASE + "/analytics_test/cube_ventes"
)

# 5. Lecture du cube sauvegarde
resultat = spark.read.format("delta").load(
    BASE + "/analytics_test/cube_ventes"
)

print("\n===== CUBE OLAP - SAFAE ASSAL =====")

print("Nombre de lignes du cube :", resultat.count())

print("\n===== TOTAL GLOBAL =====")

total = resultat.filter(
    F.col("niveau_agregation") == 15
)

total.show(truncate=False)

# 6. Analyse par categorie
print("\n===== CHIFFRE D'AFFAIRES PAR CATEGORIE =====")

spark.sql("""
    SELECT
        categorie,
        SUM(montant_total) AS chiffre_affaires,
        SUM(quantite) AS quantite_vendue
    FROM ventes
    GROUP BY categorie
    ORDER BY chiffre_affaires DESC
""").show(truncate=False)

# 7. Analyse par magasin
print("\n===== CHIFFRE D'AFFAIRES PAR MAGASIN =====")

spark.sql("""
    SELECT
        magasin_id,
        SUM(montant_total) AS chiffre_affaires,
        COUNT(*) AS nombre_transactions
    FROM ventes
    GROUP BY magasin_id
    ORDER BY chiffre_affaires DESC
""").show()

# 8. Verification de coherence
ca_gold = gold.agg(
    F.sum("montant_total")
).first()[0]

ca_cube = total.select(
    "chiffre_affaires"
).first()[0]

nb_gold = gold.count()

nb_cube = total.select(
    "nombre_transactions"
).first()[0]

assert ca_gold == ca_cube
assert nb_gold == nb_cube

print("TEST COHERENCE CHIFFRE D'AFFAIRES : OK")
print("TEST COHERENCE TRANSACTIONS : OK")

print("\nCUBE OLAP CREE AVEC SUCCES")

spark.stop()

