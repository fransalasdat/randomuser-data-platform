# Ejecutar desde PowerShell: .\scripts\Start-Orchestration.ps1
$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
$composeArgs = @('compose', '-f', 'docker-compose.ingestion.yml', '-f', 'docker-compose.storage.yml', '-f', 'docker-compose.orchestration.yml')

function Invoke-Compose {
    & docker @composeArgs @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose termino con codigo $LASTEXITCODE. Revisar la salida anterior."
    }
}

Invoke-Compose config --quiet
Invoke-Compose build airflow-apiserver
# No iniciar la ingesta continua: productor y consumidor siguen bajo control del usuario.
Invoke-Compose up -d --wait --wait-timeout 300 mongodb rustfs postgres-data pgadmin airflow-apiserver airflow-scheduler airflow-dag-processor airflow-triggerer
Invoke-Compose exec -T postgres-data sh -ec 'export PGPASSWORD="$POSTGRES_PASSWORD"; exec psql -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -c "SELECT current_database() AS database, 1 AS connection_ok;"'
Invoke-Compose exec -T airflow-scheduler python -m randomuser_data_platform.platform_connections --ensure-bucket
Invoke-Compose ps -a
Write-Output 'Servicios iniciados y conexiones de red probadas. Ejecutar check_platform_connections y check_postgres_connection en Airflow para verificar tambien las Connections del SDK.'
