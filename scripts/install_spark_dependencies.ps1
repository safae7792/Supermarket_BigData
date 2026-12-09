$ErrorActionPreference = "Stop"

Write-Host "===== INSTALLATION DES DEPENDANCES SPARK ====="

docker compose up -d --no-build --pull never spark

if ($LASTEXITCODE -ne 0) {
    throw "Erreur de demarrage Spark"
}

docker exec supermarket-spark python -m pip install --no-cache-dir -r /home/jovyan/work/requirements_spark.txt

if ($LASTEXITCODE -ne 0) {
    throw "Erreur installation des dependances"
}

docker exec supermarket-spark python -m pip check

if ($LASTEXITCODE -ne 0) {
    throw "Conflit de dependances"
}

docker exec supermarket-spark python -c "import great_expectations as gx; import deltalake; import pyspark; print('Great Expectations :', gx.__version__); print('DeltaLake :', deltalake.__version__); print('PySpark :', pyspark.__version__)"

if ($LASTEXITCODE -ne 0) {
    throw "Erreur de verification"
}

Write-Host "DEPENDANCES SPARK VALIDEES"
