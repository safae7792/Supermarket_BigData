from pathlib import Path

scripts = [
    (
        "feature_engineering.py",
        "feature_engineering_live.py"
    ),
    (
        "predict_sales.py",
        "predict_sales_live.py"
    )
]

for original, target in scripts:

    source = Path("scripts/safae") / original
    destination = Path("scripts/safae") / target

    code = source.read_text(encoding="utf-8-sig")

    old = 'BASE + "/ventes_gold"'
    new = 'BASE + "/ventes_gold_test"'

    assert old in code

    code = code.replace(old, new)

    destination.write_text(
        code,
        encoding="utf-8"
    )

    print("SCRIPT CREE :", target)

print("CHEMINS MACHINE LEARNING ACTUALISES")
