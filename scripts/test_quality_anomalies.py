
import json
import great_expectations as gx
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Supermarket_Test_Anomalies")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Creation des donnees volontairement incorrectes
data = [
    (1, 3, 8.50, 0),
    (2, -5, 10.00, 0),
    (3, 2, -20.00, 0),
    (4, 4, 15.00, 120),
    (5, None, 25.00, 0)
]

df = spark.createDataFrame(
    data,
    [
        "transaction_id",
        "quantite",
        "prix_unitaire",
        "remise"
    ]
)

print("\n===== DONNEES DE TEST =====")
df.show()

# Configuration Great Expectations
context = gx.get_context(mode="ephemeral")

source = context.data_sources.add_spark(
    name="test_anomalies_spark"
)

asset = source.add_dataframe_asset(
    name="ventes_invalides"
)

batch = asset.add_batch_definition_whole_dataframe(
    "test_batch"
)

suite = context.suites.add(
    gx.ExpectationSuite(name="test_anomalies_suite")
)

gxe = gx.expectations

# Regle 1 : quantite non nulle
suite.add_expectation(
    gxe.ExpectColumnValuesToNotBeNull(
        column="quantite"
    )
)

# Regle 2 : quantite positive
suite.add_expectation(
    gxe.ExpectColumnValuesToBeBetween(
        column="quantite",
        min_value=1
    )
)

# Regle 3 : prix positif
suite.add_expectation(
    gxe.ExpectColumnValuesToBeBetween(
        column="prix_unitaire",
        min_value=0.01
    )
)

# Regle 4 : remise valide
suite.add_expectation(
    gxe.ExpectColumnValuesToBeBetween(
        column="remise",
        min_value=0,
        max_value=100
    )
)

# Validation
validation = context.validation_definitions.add(
    gx.ValidationDefinition(
        name="test_anomalies",
        data=batch,
        suite=suite
    )
)

resultat = validation.run(
    batch_parameters={"dataframe": df}
)

print("\n===== RESULTATS DU TEST =====")
print("Validation globale :", resultat.success)

for cle, valeur in resultat.statistics.items():
    print(cle, ":", valeur)

# Sauvegarde du rapport
with open(
    "/home/jovyan/work/docs/test_anomalies_report.json",
    "w",
    encoding="utf-8"
) as fichier:
    json.dump(
        resultat.to_json_dict(),
        fichier,
        indent=4,
        default=str
    )

nb_echecs = resultat.statistics[
    "unsuccessful_expectations"
]

spark.stop()

if not resultat.success and nb_echecs == 4:
    print("TEST DE DETECTION DES ANOMALIES REUSSI")
else:
    raise SystemExit("RESULTAT INATTENDU")
