#!/usr/bin/env python3
"""Validacion de graceful shutdown (SIGTERM -> XACK) en consumidores LogiSense.

Valida que al detener un contenedor de consumidor (SIGTERM con timeout 30s):
  1. El mensaje en curso se XACKea antes de terminar.
  2. Al reiniciar, no quedan mensajes huorfanos (XPENDING == 0).
  3. Todos los mensajes inyectados se persisten en PostgreSQL (conteo exacto).

Flujo por consumidor:
  a) Inyectar N eventos al stream de entrada del consumidor.
  b) Esperar a que el pipeline completo los procese (filas exactas en PG).
  c) docker stop -t 30 <contenedor>  (SIGTERM)
  d) Esperar a que el contenedor esté detenido.
  e) docker start <contenedor>.
  f) Esperar hasta 60 s a que se procesen mensajes pendientes (XPENDING == 0).
  g) Verificar que las filas en PostgreSQL sigan siendo exactas (no duplicados).

Para agent-analyst: inyecta via API FastAPI (→ transactions:raw → router →
transactions:enrichment / analyst-group → analyst → transactions:action →
agent-action → postgres transactions).

Para agent-evaluator: publica eventos directamente en transactions:eval
(/ eval_group → evaluator → llm_evaluations), ya que el evaluator depende de
que el analyst publique ahí y de Ollama (lento).

No modifica código de negocio; solo valida la implementación actual de SIGTERM.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

import psycopg2
import redis
import requests

# ---------------------------------------------------------------------------
# Configuración (host local, puertos expuestos por docker-compose)
# ---------------------------------------------------------------------------
API_URL = os.getenv("API_URL", "http://localhost:8000")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@localhost:5434/logisense_cmd"
)

# Contenedores (nombres reales de docker-compose)
CONTAINER_ANALYST = "logisense-agent-analyst"
CONTAINER_EVALUATOR = "logisense-agent-evaluator"

# Streams y grupos reales del sistema
STREAM_ANALYST = "transactions:enrichment"
GROUP_ANALYST = "analyst-group"
STREAM_EVALUATOR = "transactions:eval"
GROUP_EVALUATOR = "eval_group"

TABLE_TRANSACTIONS = "transactions"
TABLE_EVALUATIONS = "llm_evaluations"

INJECT_COUNT = 5
STOP_TIMEOUT_S = 30
MAX_WAIT_PROCESS_S = 300
POLL_S = 1.0


def log(msg: str) -> None:
    print(f"[test_graceful_shutdown] {msg}", flush=True)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# Helpers de shell (docker)
# ---------------------------------------------------------------------------
def docker(args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["docker"] + args, capture_output=True, text=True, timeout=60
    )


def container_running(name: str) -> bool:
    out = docker(["inspect", "-f", "{{.State.Running}}", name])
    return out.stdout.strip() == "true"


def wait_container_stopped(name: str, timeout_s: int = 60) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if not container_running(name):
            return True
        time.sleep(1)
    return False


def wait_container_running(name: str, timeout_s: int = 60) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if container_running(name):
            return True
        time.sleep(1)
    return False


# ---------------------------------------------------------------------------
# API de ingesta
# ---------------------------------------------------------------------------
def post_transaction(tx: dict) -> bool:
    try:
        resp = requests.post(
            f"{API_URL}/api/v1/transactions", json=tx, timeout=5
        )
        return resp.status_code == 202
    except requests.RequestException:
        return False


# ---------------------------------------------------------------------------
# Redis
# ---------------------------------------------------------------------------
def xpending_count(stream: str, group: str) -> int:
    try:
        rdb = redis.Redis.from_url(REDIS_URL, decode_responses=True)
        info = rdb.xpending(stream, group)
        rdb.close()
        if isinstance(info, dict):
            return int(info.get("pending", 0))
        return int(info[0]) if info else 0
    except Exception as exc:
        log(f"  error leyendo XPENDING {stream}/{group}: {exc}")
        return -1


def stream_len(stream: str) -> int:
    try:
        rdb = redis.Redis.from_url(REDIS_URL, decode_responses=True)
        n = rdb.xlen(stream)
        rdb.close()
        return int(n)
    except Exception as exc:
        log(f"  error leyendo XLEN {stream}: {exc}")
        return -1


def clear_stream(stream: str, group: str | None = None) -> None:
    try:
        rdb = redis.Redis.from_url(REDIS_URL, decode_responses=True)
        rdb.delete(stream)
        if group:
            try:
                rdb.xgroup_destroy(stream, group)
                log(f"  grupo {group} destruido")
            except Exception:
                pass
        rdb.close()
        log(f"  stream {stream} limpiado")
    except Exception as exc:
        log(f"  no se pudo limpiar {stream}: {exc}")


def publish_eval_event(tx_id: str, trace_id: str) -> None:
    """Publica un evento de evaluación directamente en transactions:eval."""
    try:
        rdb = redis.Redis.from_url(REDIS_URL, decode_responses=True)
        fields = {
            "transaction_id": tx_id,
            "trace_id": trace_id,
            "original_prompt": "Transaccion de prueba para graceful shutdown.",
            "llm_response": '{"accion": "aprobar", "razon": "OK", "confidence": 0.9}',
            "traceparent": f"00-{trace_id}-{uuid.uuid4().hex[:16]}-01",
        }
        rdb.xadd(STREAM_EVALUATOR, fields, id="*")
        rdb.close()
    except Exception as exc:
        log(f"  error publicando evento en {STREAM_EVALUATOR}: {exc}")


# ---------------------------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------------------------
def pg_count(table: str) -> int:
    try:
        conn = psycopg2.connect(CMD_DB_URL)
        cur = conn.cursor()
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        n = cur.fetchone()[0]
        cur.close()
        conn.close()
        return int(n)
    except Exception as exc:
        log(f"  error consultando PostgreSQL {table}: {exc}")
        return -1


def pg_truncate(table: str) -> None:
    try:
        conn = psycopg2.connect(CMD_DB_URL)
        cur = conn.cursor()
        cur.execute(f"TRUNCATE {table} RESTART IDENTITY")
        conn.commit()
        cur.close()
        conn.close()
        log(f"  tabla {table} truncada")
    except Exception as exc:
        log(f"  no se pudo truncar {table}: {exc}")


def pg_verify_rows(table: str, expected: int) -> tuple[bool, str]:
    """Verifica que haya exactamente `expected` filas, cada una con
    trace_id válido (hex 32) y suggested_correction no vacío."""
    try:
        conn = psycopg2.connect(CMD_DB_URL)
        cur = conn.cursor()
        cur.execute(
            f"SELECT trace_id, suggested_correction FROM {table} ORDER BY evaluated_at DESC LIMIT %s",
            (expected,),
        )
        rows = cur.fetchall()
        cur.close()
        conn.close()
    except Exception as exc:
        return False, f"error consultando {table}: {exc}"

    if len(rows) != expected:
        return False, f"se esperaban {expected} filas, se encontraron {len(rows)}"

    import re

    trace_re = re.compile(r"^[0-9a-f]{32}$")
    for i, (trace_id, correction) in enumerate(rows):
        if not trace_id or not trace_re.match(str(trace_id)):
            return False, f"fila {i}: trace_id inválido: {trace_id!r}"
        if not correction or not str(correction).strip():
            return False, f"fila {i}: suggested_correction vacío: {correction!r}"

    return True, f"{expected} filas con trace_id válido y suggested_correction no vacío"


# ---------------------------------------------------------------------------
# Limpieza de estado de prueba
# ---------------------------------------------------------------------------
def cleanup_state() -> None:
    log("Limpiando estado de prueba previo...")
    pg_truncate(TABLE_TRANSACTIONS)
    pg_truncate(TABLE_EVALUATIONS)
    clear_stream(STREAM_ANALYST, GROUP_ANALYST)
    clear_stream(STREAM_EVALUATOR, GROUP_EVALUATOR)
    try:
        rdb = redis.Redis.from_url(REDIS_URL, decode_responses=True)
        rdb.delete("transactions:raw")
        rdb.delete("transactions:action")
        rdb.delete("transactions:dlq")
        rdb.close()
    except Exception:
        pass
    log("Estado limpio.")


# ---------------------------------------------------------------------------
# Inyección de carga vía API
# ---------------------------------------------------------------------------
def inject_transactions(count: int) -> int:
    log(f"Inyectando {count} transacciones via API (fire-and-forget)...")
    sent = 0
    for i in range(count):
        tx = {
            "transaction_id": str(uuid.uuid4()),
            "store_id": f"STORE-GS-{i % 3}",
            "product_id": f"PROD-GS-{i}",
            "quantity": (i % 5) + 1,
            "unit_price": round(10.0 + (i % 3), 2),
            "timestamp": now_iso(),
        }
        if post_transaction(tx):
            sent += 1
        if (i + 1) % 5 == 0:
            log(f"  enviadas {i + 1}/{count}")
    log(f"  inyectadas {sent}/{count} transacciones")
    return sent


# ---------------------------------------------------------------------------
# Esperar a que mensajes lleguen al stream de entrada
# ---------------------------------------------------------------------------
def wait_stream_has_messages(stream: str, expected: int, timeout_s: int = 30) -> bool:
    log(f"Esperando a que {stream} tenga al menos {expected} mensajes...")
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        n = stream_len(stream)
        if n >= expected:
            log(f"  {stream} tiene {n} mensajes (>= {expected})")
            return True
        time.sleep(POLL_S)
    n = stream_len(stream)
    log(f"  TIEMPO AGOTADO: {stream} tiene {n} mensajes (< {expected})")
    return False


# ---------------------------------------------------------------------------
# Esperar a que el pipeline complete (filas exactas en PostgreSQL)
# ---------------------------------------------------------------------------
def wait_pg_rows(table: str, expected: int, timeout_s: int = 120) -> bool:
    log(f"Esperando a que {table} tenga exactamente {expected} filas "
        f"(maximo {timeout_s}s)...")
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        n = pg_count(table)
        if n == expected:
            log(f"  {table} tiene exactamente {expected} filas")
            return True
        log(f"  {table} tiene {str(n)} filas (esperadas {expected})...")
        time.sleep(POLL_S)
    n = pg_count(table)
    log(f"  TIEMPO AGOTADO: {table} tiene {n} filas (<> {expected})")
    return False


# ---------------------------------------------------------------------------
# Esperar a que el consumidor procese todos los mensajes (XPENDING == 0)
# ---------------------------------------------------------------------------
def wait_xpending_zero(stream: str, group: str, timeout_s: int = MAX_WAIT_PROCESS_S) -> int:
    log(f"Esperando a que XPENDING {stream}/{group} == 0 (maximo {timeout_s}s)...")
    deadline = time.time() + timeout_s
    last = -1
    while time.time() < deadline:
        last = xpending_count(stream, group)
        if last == 0:
            log(f"  XPENDING {stream}/{group} = 0")
            return 0
        time.sleep(2)
    log(f"  TIEMPO AGOTADO: XPENDING {stream}/{group} = {last}")
    return last


# ---------------------------------------------------------------------------
# Validacion de un consumidor
# ---------------------------------------------------------------------------
def validate_consumer(
    name: str,
    container: str,
    stream: str,
    group: str,
    table: str,
    expected_rows: int,
    inject_via_api: bool = True,
    verify_rows_content: bool = False,
) -> bool:
    log("")
    log("==============================================")
    log(f"Validando graceful shutdown: {name}")
    log("==============================================")

    # a) Inyectar eventos al stream de entrada
    if inject_via_api:
        sent = inject_transactions(INJECT_COUNT)
        if sent != INJECT_COUNT:
            log(f"  ADVERTENCIA: se inyectaron {sent}/{INJECT_COUNT}")
        # Esperar a que lleguen al stream de entrada del consumidor
        if not wait_stream_has_messages(stream, sent):
            log(f"  No todos los mensajes llegaron al stream {stream}")
    else:
        # Para el evaluator: publicar eventos directamente en transactions:eval
        for i in range(INJECT_COUNT):
            tx_id = str(uuid.uuid4())
            trace_id = uuid.uuid4().hex[:32]
            publish_eval_event(tx_id, trace_id)
        log(f"  publicados {INJECT_COUNT} eventos en {stream}")
        if not wait_stream_has_messages(stream, INJECT_COUNT):
            log(f"  No todos los eventos llegaron al stream {stream}")

    # c) Mostrar XPENDING antes del reinicio (mientras hay mensajes en proceso)
    pend_before = xpending_count(stream, group)
    log(f"  XPENDING ANTES del reinicio: {pend_before}")

    # d) docker stop -t 30
    log(f"Ejecutando: docker stop -t {STOP_TIMEOUT_S} {container}")
    out = docker(["stop", "-t", str(STOP_TIMEOUT_S), container])
    if out.returncode != 0:
        log(f"  ERROR al detener {container}: {out.stderr.strip()}")
        return False
    log(f"  {container} detenido.")

    # e) Esperar a que el contenedor esté detenido
    if not wait_container_stopped(container, timeout_s=60):
        log(f"  ERROR: {container} no se detuvo en 60 s")
        return False
    log(f"  {container} confirmado detenido.")

    # f) docker start
    log(f"Ejecutando: docker start {container}")
    out = docker(["start", container])
    if out.returncode != 0:
        log(f"  ERROR al iniciar {container}: {out.stderr.strip()}")
        return False
    log(f"  {container} iniciado.")

    # g) Esperar a que el contenedor esté corriendo
    if not wait_container_running(container, timeout_s=60):
        log(f"  ERROR: {container} no está corriendo tras start")
        return False
    log(f"  {container} confirmado corriendo.")

    # h) Esperar a que se procesen mensajes pendientes (XPENDING == 0)
    pend_after = wait_xpending_zero(stream, group)

    # i) Esperar a que el pipeline downstream termine (filas exactas en PG)
    if not wait_pg_rows(table, expected_rows, timeout_s=MAX_WAIT_PROCESS_S):
        log(f"  ADVERTENCIA: no se alcanzaron {expected_rows} filas tras reiniciar")

    # j) Verificar conteo y contenido en PostgreSQL
    rows = pg_count(table)
    log(f"  Filas en PostgreSQL ({table}): {rows} (esperadas: {expected_rows})")

    content_ok = True
    if verify_rows_content and rows == expected_rows:
        ok, msg = pg_verify_rows(table, expected_rows)
        log(f"  Contenido de filas: {msg}")
        content_ok = ok
    elif verify_rows_content and rows != expected_rows:
        content_ok = False
        log(f"  [ADVERTENCIA] No se verificó contenido: filas != {expected_rows}")

    # j) Veredicto
    # El graceful shutdown se valida por XPENDING == 0 (no quedan mensajes
    # huorfanos tras el reinicio).
    graceful_ok = (pend_after == 0)
    rows_ok = (rows == expected_rows)

    if graceful_ok and rows_ok and content_ok:
        log(f"  [OK] {name}: GRACEFUL SHUTDOWN VALIDADO")
        log(f"         XPENDING=0 (no hay mensajes huorfanos)")
        log(f"         Filas en {table}: {rows} (exactas)")
        if verify_rows_content:
            log(f"         Contenido: trace_id válido y suggested_correction no vacío")
    else:
        log(f"  [FALLO] {name}: GRACEFUL SHUTDOWN CON PROBLEMAS")
        if not graceful_ok:
            log(f"         XPENDING={pend_after} (esperado 0)")
        if not rows_ok:
            log(f"         Filas en {table}: {rows} (esperadas {expected_rows})")
        if verify_rows_content and not content_ok:
            log(f"         Contenido de filas: inválido")

    return graceful_ok and rows_ok and content_ok


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> int:
    failures: list[str] = []

    log("==============================================")
    log("Validacion de graceful shutdown (SIGTERM -> XACK)")
    log("==============================================")

    # Verificar que los contenedores estén corriendo inicialmente
    for c in (CONTAINER_ANALYST, CONTAINER_EVALUATOR):
        if not container_running(c):
            log(f"ERROR: {c} no está corriendo antes de empezar")
            return 1
    log("Contenedores iniciales: agent-analyst y agent-evaluator corriendo.")

    # Limpiar estado
    cleanup_state()

    # --- Analyst: inyecta via API, pipeline completo → PostgreSQL transactions
    ok_analyst = validate_consumer(
        name="agent-analyst",
        container=CONTAINER_ANALYST,
        stream=STREAM_ANALYST,
        group=GROUP_ANALYST,
        table=TABLE_TRANSACTIONS,
        expected_rows=INJECT_COUNT,
        inject_via_api=True,
    )
    if not ok_analyst:
        failures.append("agent-analyst: graceful shutdown falló")

    # Pequeña pausa entre pruebas
    time.sleep(3)

    # --- Evaluator: publica directamente en transactions:eval → llm_evaluations
    ok_evaluator = validate_consumer(
        name="agent-evaluator",
        container=CONTAINER_EVALUATOR,
        stream=STREAM_EVALUATOR,
        group=GROUP_EVALUATOR,
        table=TABLE_EVALUATIONS,
        expected_rows=INJECT_COUNT,
        inject_via_api=False,
        verify_rows_content=True,
    )
    if not ok_evaluator:
        failures.append("agent-evaluator: graceful shutdown falló")

    # Resumen final
    log("")
    log("==============================================")
    log("VEREDICTO FINAL")
    log("==============================================")
    if failures:
        log("[FALLO] GRACEFUL SHUTDOWN NO VALIDADO")
        for f in failures:
            log(f"  - {f}")
        return 1

    log("[OK] GRACEFUL SHUTDOWN VALIDADO")
    log("  - agent-analyst: XPENDING=0, filas exactas en PostgreSQL")
    log("  - agent-evaluator: XPENDING=0, filas exactas en llm_evaluations")
    log("  - No se perdieron mensajes durante los reinicios forzados.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
