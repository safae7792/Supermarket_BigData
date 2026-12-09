
$ErrorActionPreference = "Stop"

Set-Location (Join-Path $PSScriptRoot "..\..")

$container = "supermarket-spark-safae"

$scripts = @(
    "gold_reconciliation.py",
    "cube_analytique.py",
    "analyse_decisionnelle.py",
    "predict_sales.py",
    "export_dashboard.py"
)

Write-Host "===== PIPELINE SAFAE ASSAL =====" -ForegroundColor Cyan

foreach ($script in $scripts) {

    Write-Host "`nExecution : $script" -ForegroundColor Yellow

    docker exec $container spark-submit `
        --driver-memory 1g `
        --conf spark.jars.repositories=https://repo.maven.apache.org/maven2 `
        --packages io.delta:delta-spark_2.13:4.0.0 `
        "/home/jovyan/work/scripts/safae/$script"

    if ($LASTEXITCODE -ne 0) {
        throw "Echec du traitement : $script"
    }

    Write-Host "$script : OK" -ForegroundColor Green
}

python scripts\safae\audit_governance.py

if ($LASTEXITCODE -ne 0) {
    throw "Echec audit gouvernance"
}

Write-Host "`n===== RESUME PIPELINE =====" -ForegroundColor Cyan

Write-Host "Traitements Spark : 5/5 OK"
Write-Host "Audit gouvernance : OK"
Write-Host "PIPELINE AUTOMATISE REUSSI" -ForegroundColor Green

