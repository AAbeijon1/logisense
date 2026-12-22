#!/usr/bin/env python
"""Test de Validación del Dashboard — Nivel 3.

Valida que las métricas y heartbeats de los agentes del Nivel 3 estén
disponibles en Redis para que el dashboard Streamlit las muestre:

    1. Inyecta 5 transacciones válidas en transactions:raw
       -> agent-router publica en transactions:enrichment e incrementa
          metrics:routing:cloud (o local si CB OPEN).
    2. Inyecta 1 mensaje en transactions:dlq con remediation_count=2
       -> agent-remediator lo envía a transactions:dlq-final e incrementa
          metrics:remediation:failed.
    3. Inyecta 1 mensaje en transactions:dlq con remediation_count=0 y
       campos incompletos -> agent-remediator lo repara (heurística), lo
          reinyecta en transactions:raw e incrementa
          metrics:remediation:success.
    4. Espera 10 s para que los agentes procesen y Streamlit actualice.
    5. Consulta Redis y verifica:
       - metrics:routing:cloud >= 5 (o cloud+local = 7)
       - metrics:remediation:success >= 1
       - metrics:remediation:failed >= 1
       - Las 4 claves agent:heartbeat:* existen.
    6. Imprime resumen final.
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import psycopg2
import redis

# ---------------------------------------------------------------------------
# Configuración (conexión desde el HOST a los contenedores Docker)
# ---------------------------------------------------------------------------
CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@localhost:5434/logisense_cmd"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

STREAM_RAW = "transactions:raw"
STREAM_DLQ = "transactions:dlq"

CB_STATE_KEY = "cb:state:openrouter"
CB_FAILURES_KEY = "cb:failures"

DLQ_MAX_RETRIES = int(os.getenv("DLQ_MAX_RETRIES", "3"))
REMEDIATION_MAX_ATTEMPTS = int(os.getenv("REMEDIATION_MAX_ATTEMPTS", "2"))

HEARTBEAT_KEYS = [
    "agent:heartbeat:router",
    "agent:heartbeat:analyst",
    "agent:heartbeat:action",
    "agent:heartbeat:remediator",
]

FAILURES: list[str] = []


def title(text: str) -> None:
    print(f"\n{'='*70}\n{text}\n{'='*70}")


def ok(msg: str) -> None:
    print(f"  [OK] {msg}")


def fail(msg: str) -> None:
    print(f"  [FAIL] {msg}")
    FAILURES.append(msg)


def info(msg: str) -> None:
    print(f"  .  {msg}")


def redis_client() -> redis.Redis:
    return redis.Redis.from_url(
        REDIS_URL, decode_responses=True, socket_connect_timeout=2
    )


def cleanup() -> None:
    title("[0/5] Limpieza inicial (streams, tablas, claves métricas y CB)")
    r = redis_client()
    try:
        for s in (STREAM_RAW, "transactions:enrichment", "transactions:action", STREAM_DLQ, "transactions:dlq-final"):
            r.delete(s)
        # Borrar métricas y heartbeats previos
        metric_keys = r.keys("metrics:*") + r.keys("agent:heartbeat:*")
        if metric_keys:
            r.delete(*metric_keys)
            info(f"Claves de métricas/heartbeat borradas: {len(metric_keys)}")
        # CB inicialmente CERRADO
        r.delete(CB_STATE_KEY, CB_FAILURES_KEY)
        r.set(CB_STATE_KEY, "CLOSED")
        r.set(CB_FAILURES_KEY, "0")
        info("CB inicial: CLOSED, fallos=0")
    finally:
        r.close()

    # Truncar tabla de transacciones en postgres-cmd
    conn = psycopg2.connect(CMD_DB_URL, connect_timeout=10)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE transactions RESTART IDENTITY CASCADE;")
        info("Tabla transactions truncada en postgres-cmd")
    finally:
        conn.close()


def xadd_raw(r: redis.Redis, tx: dict) -> str:
    fields = {
        "transaction_id": str(tx["transaction_id"]),
        "store_id": tx["store_id"],
        "product_id": tx["product_id"],
        "quantity": str(tx["quantity"]),
        "unit_price": str(tx["unit_price"]),
        "timestamp": tx["timestamp"],
        "correlation_id": str(tx.get("correlation_id") or uuid.uuid4()),
    }
    return r.xadd(STREAM_RAW, fields)


def xadd_dlq(fields: dict) -> str:
    r = redis_client()
    try:
        return r.xadd(STREAM_DLQ, fields)
    finally:
        r.close()


def build_valid(i: int) -> dict:
    return {
        "transaction_id": str(uuid.uuid4()),
        "store_id": "TIENDA-DASH",
        "product_id": f"PROD-DASH-{i}",
        "quantity": 1,
        "unit_price": 10.0,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def build_poison_pill_dlq_final() -> dict:
    """Mensaje en DLQ con remediation_count >= 2 -> va a DLQ-Final."""
    return {
        "transaction_id": str(uuid.uuid4()),
        "store_id": "TIENDA-DASH",
        "product_id": "PROD-DLQ-FINAL",
        "quantity": 1,
        "unit_price": 10.0,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "correlation_id": str(uuid.uuid4()),
        "x-routing-target": "cloud",
        "dlq_reason": "Prueba de límite del dashboard",
        "dlq_error": "Mensaje irreparable",
        "remediation_count": str(REMEDIATION_MAX_ATTEMPTS),  # ya en el límite
        "source_stream": "test-dashboard",
        "source_id": "test-dashboard-001",
    }


def build_poison_pill_remediable() -> dict:
    """Mensaje en DLQ con remediation_count=0 y campos faltantes -> remediable."""
    return {
        # transaction_id ausente a propósito -> el remediator lo rellena con heurística
        "store_id": "TIENDA-DASH",
        "product_id": "PROD-REMED",
        "quantity": "cinco",  # no numérico -> el remediator lo corrige a 1
        "unit_price": "diez",  # no numérico -> el remediator lo corrige a 10.0
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "correlation_id": str(uuid.uuid4()),
        "x-routing-target": "cloud",
        "dlq_reason": "Campos faltantes o inválidos para prueba de remediación exitosa",
        "dlq_error": "ValueError: campos faltantes o tipos inválidos",
        "remediation_count": "0",
        "source_stream": "test-dashboard",
        "source_id": "test-dashboard-002",
    }


def wait_for_heartbeats(timeout_s: float = 20.0) -> dict[str, bool]:
    """Espera a que aparezcan las 4 claves de heartbeat en Redis."""
    r = redis_client()
    deadline = time.monotonic() + timeout_s
    result: dict[str, bool] = {}
    try:
        while time.monotonic() < deadline:
            result = {k: (r.get(k) is not None) for k in HEARTBEAT_KEYS}
            if all(result.values()):
                return result
            time.sleep(0.5)
        return result
    finally:
        r.close()


def read_metric(key: str) -> int:
    r = redis_client()
    try:
        raw = r.get(key)
        return int(raw) if raw else 0
    finally:
        r.close()


def count_in_db() -> int:
    conn = psycopg2.connect(CMD_DB_URL, connect_timeout=10)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM transactions")
            return int(cur.fetchone()[0])
    finally:
        conn.close()


async def main_async() -> int:
    print("=" * 70)
    print("  TEST DE VALIDACIÓN — DASHBOARD NIVEL 3 (Métricas + Heartbeats)")
    print("=" * 70)
    print(f"CMD_DB_URL = {CMD_DB_URL}")
    print(f"REDIS_URL  = {REDIS_URL}")

    cleanup()

    # --- Fase 1: 5 transacciones válidas -> métricas de routing ---
    title("[1/5] Inyectar 5 transacciones válidas (métricas de routing)")
    r = redis_client()
    try:
        for tx in [build_valid(i) for i in range(5)]:
            xadd_raw(r, tx)
        info("5 transacciones válidas inyectadas en transactions:raw")
    finally:
        r.close()

    # --- Fase 2: 1 mensaje en DLQ con remediation_count=2 -> DLQ-Final (fallida) ---
    title("[2/5] Inyectar mensaje irreparable en DLQ (métrica remediación fallida)")
    xadd_dlq(build_poison_pill_dlq_final())
    info("Mensaje irreparable inyectado en transactions:dlq (remediation_count=2)")

    # --- Fase 3: 1 mensaje en DLQ remediable -> remediación exitosa ---
    title("[3/5] Inyectar mensaje remediable en DLQ (métrica remediación exitosa)")
    xadd_dlq(build_poison_pill_remediable())
    info("Mensaje remediable inyectado en transactions:dlq (remediation_count=0)")

    # --- Fase 4: Esperar procesamiento y heartbeats ---
    title("[4/5] Esperar procesamiento de agentes y heartbeats (10 s)")
    heartbeats = wait_for_heartbeats(timeout_s=20.0)
    for name in ("router", "analyst", "action", "remediator"):
        alive = heartbeats.get(f"agent:heartbeat:{name}", False)
        if alive:
            ok(f"Heartbeat presente: agent:heartbeat:{name}")
        else:
            fail(f"Heartbeat AUSENTE: agent:heartbeat:{name}")
    time.sleep(2)  # margen adicional para que se procesen los mensajes

    # --- Fase 5: Verificar métricas en Redis ---
    title("[5/5] Verificar métricas en Redis para el dashboard")
    cloud = read_metric("metrics:routing:cloud")
    local = read_metric("metrics:routing:local")
    rem_success = read_metric("metrics:remediation:success")
    rem_failed = read_metric("metrics:remediation:failed")
    dlq_len = r.xlen(STREAM_DLQ) if (r := redis_client()) else 0
    r.close()
    dlq_final_len = redis_client().xlen("transactions:dlq-final")
    redis_client().close()

    print(f"  metrics:routing:cloud  = {cloud}")
    print(f"  metrics:routing:local  = {local}")
    print(f"  metrics:routing:total  = {cloud + local}")
    print(f"  metrics:remediation:success = {rem_success}")
    print(f"  metrics:remediation:failed  = {rem_failed}")
    print(f"  XLEN transactions:dlq       = {dlq_len}")
    print(f"  XLEN transactions:dlq-final = {dlq_final_len}")
    print(f"  Transacciones en postgres-cmd = {count_in_db()}")

    # Verificaciones
    if cloud + local < 5:
        fail(f"Esperaban al menos 5 transacciones enrutadas (cloud+local), obtuvo {cloud + local}")
    else:
        ok(f"Routing: {cloud + local} transacciones enrutadas (cloud={cloud}, local={local})")

    if rem_success < 1:
        fail(f"Esperaban al menos 1 remediación exitosa, obtuvo {rem_success}")
    else:
        ok(f"Remediación exitosa: {rem_success} >= 1")

    if rem_failed < 1:
        fail(f"Esperaban al menos 1 remediación fallida (DLQ-Final), obtuvo {rem_failed}")
    else:
        ok(f"Remediación fallida: {rem_failed} >= 1")

    missing_hb = [k for k in HEARTBEAT_KEYS if not heartbeats.get(k, False)]
    if missing_hb:
        fail(f"Heartbeats ausentes: {missing_hb}")
    else:
        ok("Las 4 claves de heartbeat existen (router, analyst, action, remediator)")

    # --- Resumen final ---
    title("[FINAL] Resultado de validación del dashboard Nivel 3")
    print(f"  metrics:routing:cloud  = {cloud}")
    print(f"  metrics:routing:local  = {local}")
    print(f"  metrics:remediation:success = {rem_success}")
    print(f"  metrics:remediation:failed  = {rem_failed}")
    print(f"  XLEN transactions:dlq       = {dlq_len}")
    print(f"  XLEN transactions:dlq-final = {dlq_final_len}")
    print(f"  Transacciones en postgres-cmd = {count_in_db()}")
    print(f"  Heartbeats: {all(heartbeats.values())} de 4 presentes")

    if FAILURES:
        print("\n❌ VALIDACIÓN DE DASHBOARD FALLIDA")
        for item in FAILURES:
            print(f"    - {item}")
        return 1

    print("\n[OK] VALIDACION DE DASHBOARD NIVEL 3 COMPLETADA")
    print(f"   - Routing: cloud={cloud}, local={local}, total={cloud + local}")
    print(f"   - Remediación: éxito={rem_success}, fallido={rem_failed}")
    print(f"   - DLQ: {dlq_len}, DLQ-Final: {dlq_final_len}")
    print(f"   - Heartbeats: 4/4 presentes")
    print(f"   - Transacciones en postgres-cmd: {count_in_db()}")
    return 0


def main() -> int:
    import asyncio

    return asyncio.run(main_async())


if __name__ == "__main__":
    sys.exit(main())
