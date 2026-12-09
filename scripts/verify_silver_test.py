from deltalake import DeltaTable

path = "/home/jovyan/work/lakehouse/silver/ventes_streaming_test"

table = DeltaTable(path)
df = table.to_pandas()

print("===== VERIFICATION SILVER CDC =====")
print("Version Delta :", table.version())
print("Nombre de transactions actives :", len(df))
print("Nombre de colonnes :", len(df.columns))

assert len(df) == 0
assert len(df.columns) == 16

print("TEST DELETE SILVER REUSSI")
