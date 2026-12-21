# =============================================================================
# LogiSense - crea el esqueleto del proyecto (PowerShell).
# Uso:  .\bootstrap.ps1              (crea .\logisense)
#       .\bootstrap.ps1 otra_ruta
# Idempotente: no sobrescribe archivos existentes.
# =============================================================================
param([string]$Root = "logisense")

$dirs = @(
  "$Root/services/ingest",
  "$Root/services/workers",
  "$Root/services/dashboard",
  "$Root/services/projection",
  "$Root/scripts"
)

$files = @(
  "$Root/docker-compose.yml",
  "$Root/.env.example",
  "$Root/services/ingest/Dockerfile",
  "$Root/services/ingest/requirements.txt",
  "$Root/services/ingest/main.py",
  "$Root/services/projection/Dockerfile",
  "$Root/services/projection/requirements.txt",
  "$Root/services/projection/main.py",
  "$Root/services/workers/Dockerfile",
  "$Root/services/workers/requirements.txt",
  "$Root/services/workers/main.py",
  "$Root/services/dashboard/Dockerfile",
  "$Root/services/dashboard/requirements.txt",
  "$Root/services/dashboard/app.py",
  "$Root/scripts/init_db.sql"
)

foreach ($d in $dirs) { New-Item -ItemType Directory -Force -Path $d | Out-Null }
foreach ($f in $files) {
  if (-not (Test-Path $f)) { New-Item -ItemType File -Force -Path $f | Out-Null }
}

Write-Host "Estructura creada en $Root/"
Get-ChildItem -Recurse $Root | Select-Object FullName
