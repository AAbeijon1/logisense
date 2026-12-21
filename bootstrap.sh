#!/usr/bin/env bash
# =============================================================================
# LogiSense - crea el esqueleto del proyecto.
# Uso:  bash bootstrap.sh            (crea ./logisense)
#       bash bootstrap.sh otra_ruta  (crea ./otra_ruta)
# Idempotente: no sobrescribe archivos existentes.
# =============================================================================
set -euo pipefail

ROOT="${1:-logisense}"

mkdir -p \
  "$ROOT/services/ingest" \
  "$ROOT/services/workers" \
  "$ROOT/services/dashboard" \
  "$ROOT/services/projection" \
  "$ROOT/scripts"

# Archivos vacíos que se rellenan a mano
touch "$ROOT/docker-compose.yml"
touch "$ROOT/.env.example"
touch "$ROOT/services/ingest/Dockerfile"
touch "$ROOT/services/ingest/requirements.txt"
touch "$ROOT/services/ingest/main.py"
touch "$ROOT/services/projection/Dockerfile"
touch "$ROOT/services/projection/requirements.txt"
touch "$ROOT/services/projection/main.py"
touch "$ROOT/services/workers/Dockerfile"
touch "$ROOT/services/workers/requirements.txt"
touch "$ROOT/services/workers/main.py"
touch "$ROOT/services/dashboard/Dockerfile"
touch "$ROOT/services/dashboard/requirements.txt"
touch "$ROOT/services/dashboard/app.py"
touch "$ROOT/scripts/init_db.sql"

echo "Estructura creada en $ROOT/"
find "$ROOT" -type f -o -type d | sort
