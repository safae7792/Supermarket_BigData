from pathlib import Path

source = Path("scripts/safae/gold_reconciliation_test.py")
target = Path("scripts/safae/gold_reconciliation_live.py")

code = source.read_text(encoding="utf-8-sig")

# Suppression des assertions propres au scenario initial

marker = "# Tests supplementaires du scenario CDC"

assert marker in code

code = code.split(marker, 1)[0]

# Test de suppression independant des transactions reelles

start = code.index("# Test simule : suppression")
end = code.index("assert nb_doublons == 0", start)

simulation = """
# Test independant de suppression Batch par CDC

simulation_batch = spark.createDataFrame(
    [(1,), (2,)],
    ["transaction_id"]
)

simulation_deleted = spark.createDataFrame(
    [(1,)],
    ["transaction_id"]
)

simulation_result = simulation_batch.join(
    simulation_deleted,
    "transaction_id",
    "left_anti"
)

assert simulation_result.count() == 1

assert simulation_result.filter(
    F.col("transaction_id") == 1
).count() == 0

"""

code = code[:start] + simulation + code[end:]

# Ajout de controles dynamiques

code += """

# Verification dynamique du nombre de transactions

expected_ids = (
    batch.select("transaction_id")
    .unionByName(streaming.select("transaction_id"))
    .distinct()
    .join(deleted, "transaction_id", "left_anti")
)

expected_count = expected_ids.count()

assert nb_gold == expected_count

actual_ids = resultat.select("transaction_id")

assert expected_ids.join(
    actual_ids, "transaction_id", "left_anti"
).count() == 0

assert actual_ids.join(
    expected_ids, "transaction_id", "left_anti"
).count() == 0

# Verification de la priorite des ventes CDC

columns = [
    "transaction_id",
    "produit_id",
    "quantite",
    "montant_total",
    "source"
]

expected_streaming = streaming.select(*columns)

actual_streaming = (
    resultat.join(active, "transaction_id", "inner")
    .select(*columns)
)

assert expected_streaming.exceptAll(
    actual_streaming
).count() == 0

assert actual_streaming.exceptAll(
    expected_streaming
).count() == 0

print("Transactions Gold attendues :", expected_count)
print("Transactions Gold obtenues :", nb_gold)

print("TEST NOMBRE DYNAMIQUE : OK")
print("TEST COHERENCE DES IDENTIFIANTS : OK")
print("TEST PRIORITE CDC : OK")
print("RECONCILIATION GOLD DYNAMIQUE REUSSIE")

spark.stop()
"""

code = code.replace(
    "Safae_Gold_Reconciliation_Test",
    "Supermarket_Gold_Reconciliation_Live"
)

code = code.replace(
    'print("\\nRECONCILIATION GOLD FINALE REUSSIE")',
    ''
)

target.write_text(code, encoding="utf-8")

print("SCRIPT GOLD DYNAMIQUE CREE")
print("SCRIPT DE TEST ORIGINAL CONSERVE")
