#!/usr/bin/env python
"""Test E2E · Nivel 3, Paso 2 · DLQ + Optimización de Modelo (DeepSeek).

Valida:

    fastapi-ingest -> transactions:raw
        -> agent-router (grupo router-group)  [OpenRouter primario, Ollama solo fallback si CB OPEN]
            -> transactions:enrichment (con retry_count=0)
        -> agent-analyst (grupo analyst-group)  [OpenRouter DeepSeek por defecto]
            -> transactions:action
        -> agent-action (grupo action-group)    [postgres-cmd, ON CONFLICT]

DLQ (Dead Letter Queue):
  - Si el analista o el agente de acción lanzan una excepción, leen retry_count.
  - retry_count < 3: incrementa, re-publica en el mismo stream de origen, XACK.
  - retry_count >= 3: publica en transactions:dlq con dlq_reason="Max retries exceeded", XACK.

Ejecución:

    docker compose run --rm validation
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import psycopg2
import redis
from redis.exceptions import ResponseError

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@postgres-cmd:5432/logisense_cmd"
)
QRY_DB_URL = os.getenv(
    "QRY_DB_URL", "postgresql://logisense:secret@postgres-qry:5432/logisense_qry"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

STREAM_RAW = "transactions:raw"
STREAM_ENRICHMENT = "transactions:enrichment"
STREAM_ACTION = "transactions:action"
STREAM_DLQ = "transactions:dlq"

CB_STATE_KEY = "cb:state:openrouter"
CB_FAILURES_KEY = "cb:failures"

CB_FAILURE_THRESHOLD = int(os.getenv("CB_FAILURE_THRESHOLD", "5"))
DLQ_MAX_RETRIES = int(os.getenv("DLQ_MAX_RETRIES", "3"))

ROUTER_GROUP = "router-group"
ANALYST_GROUP = "analyst-group"
ACTION_GROUP = "action-group"

TOTAL_VALID = 5  # 3 iniciales + 2 tras la prueba de no-bloqueo
TOTAL_EN_DB = 5  # idem: todas las válidas llegan a PostgreSQL

FAILURES: list[str] = []


def title(text: str) -> None:
    print(f"\n{'='*70}\n{text}\n{'='*70}")


def ok(msg: str) -> None:
    print(f"  ✅ {msg}")


def fail(msg: str) -> None:
    print(f"  ❌ {msg}")
    FAILURES.append(msg)


def info(msg: str) -> None:
    print(f"  ·  {msg}")


# ---------------------------------------------------------------------------
# Utilidades SQL / Redis
# ---------------------------------------------------------------------------
def run_sql(url: str, statements: list[str], label: str) -> None:
    conn = psycopg2.connect(url, connect_timeout=10)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            for stmt in statements:
                cur.execute(stmt)
                info(f"OK -> {stmt}")
    finally:
        conn.close()


def redis_client() -> redis.Redis:
    return redis.Redis.from_url(
        REDIS_URL, decode_responses=True, socket_connect_timeout=2
    )


def cleanup() -> None:
    title("[0/7] Limpieza inicial (streams, tablas, claves CB y grupos de consumo)")
    run_sql(QRY_DB_URL, ["TRUNCATE TABLE transactions RESTART IDENTITY CASCADE;"], "postgres-qry")
    run_sql(CMD_DB_URL, ["TRUNCATE TABLE transactions RESTART IDENTITY CASCADE;"], "postgres-cmd")
    r = redis_client()
    try:
        for s in (STREAM_RAW, STREAM_ENRICHMENT, STREAM_ACTION, STREAM_DLQ):
            r.delete(s)
        for stream, group in (
            (STREAM_RAW, ROUTER_GROUP),
            (STREAM_ENRICHMENT, ANALYST_GROUP),
            (STREAM_ACTION, ACTION_GROUP),
            (STREAM_DLQ, ANALYST_GROUP),
            (STREAM_DLQ, ACTION_GROUP),
        ):
            try:
                r.xgroup_delete(stream, group)
            except Exception:
                pass
            try:
                r.xgroup_create(stream, group, id="0", mkstream=True)
            except ResponseError as exc:
                if "BUSYGROUP" not in str(exc):
                    raise
                info(f"Grupo '{group}' ya existe en '{stream}' (vacío); se reutiliza.")
        # CB inicialmente CERRADO.
        r.delete(CB_STATE_KEY, CB_FAILURES_KEY)
        r.set(CB_STATE_KEY, "CLOSED")
        r.set(CB_FAILURES_KEY, "0")
        info("CB inicial: cb:state:openrouter=CLOSED, cb:failures=0")
        info("Streams y grupos de consumo limpiados/recreados")
    finally:
        r.close()


def read_cb_state() -> str | None:
    r = redis_client()
    try:
        return r.get(CB_STATE_KEY)
    finally:
        r.close()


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


def xadd_enrichment(fields: dict) -> str:
    """Inyecta directamente en transactions:enrichment (salta el router)."""
    r = redis_client()
    try:
        return r.xadd(STREAM_ENRICHMENT, fields)
    finally:
        r.close()


def build_valid(i: int) -> dict:
    return {
        "transaction_id": str(uuid.uuid4()),
        "store_id": "TIENDA-E2E",
        "product_id": f"PROD-VALID-{i}",
        "quantity": 1,
        "unit_price": 10.0,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def build_poison_pill() -> dict:
    """Payload malformado: falta transaction_id (campo requerido por el analista)."""
    return {
        "store_id": "TIENDA-E2E",
        "product_id": "PROD-POISON",
        "quantity": 1,
        "unit_price": 10.0,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        # transaction_id ausente a propósito -> ValueError en el analista
        "correlation_id": str(uuid.uuid4()),
        "x-routing-target": "cloud",
    }


# ---------------------------------------------------------------------------
# Lectura de streams
# ---------------------------------------------------------------------------
def xrange_stream(stream: str) -> list[tuple[str, dict]]:
    r = redis_client()
    try:
        return r.xrange(stream, "-", "+")
    finally:
        r.close()


def wait_for_action_count(expected: int, timeout_s: float = 60.0) -> list[tuple[str, dict]]:
    """Espera hasta que haya al menos `expected` mensajes en transactions:action."""
    r = redis_client()
    deadline = time.monotonic() + timeout_s
    try:
        while time.monotonic() < deadline:
            msgs = r.xrange(STREAM_ACTION, "-", "+")
            if len(msgs) >= expected:
                return msgs
            time.sleep(0.5)
        return r.xrange(STREAM_ACTION, "-", "+")
    finally:
        r.close()


def wait_for_dlq_count(expected: int, timeout_s: float = 60.0) -> list[tuple[str, dict]]:
    """Espera hasta que haya al menos `expected` mensajes en transactions:dlq."""
    r = redis_client()
    deadline = time.monotonic() + timeout_s
    try:
        while time.monotonic() < deadline:
            msgs = r.xrange(STREAM_DLQ, "-", "+")
            if len(msgs) >= expected:
                return msgs
            time.sleep(0.5)
        return r.xrange(STREAM_DLQ, "-", "+")
    finally:
        r.close()


def summarize_action_routes(
    msgs: list[tuple[str, dict]],
) -> tuple[int, int, list[tuple[str, str, str, str]]]:
    """Devuelve (local, cloud, detalle) donde detalle = (txid, target, source, corr)."""
    local = cloud = 0
    detalle: list[tuple[str, str, str, str]] = []
    for _stream_id, fields in msgs:
        target = fields.get("x-routing-target", "?")
        source = fields.get("enrichment_source", "?")
        txid = fields.get("transaction_id", "")[:8]
        corr = fields.get("correlation_id", "")[:8]
        detalle.append((txid, target, source, corr))
        if target == "local":
            local += 1
        elif target == "cloud":
            cloud += 1
    return local, cloud, detalle


def count_in_db() -> int:
    conn = psycopg2.connect(CMD_DB_URL, connect_timeout=10)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM transactions")
            return int(cur.fetchone()[0])
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Inyección + espera de procesamiento
# ---------------------------------------------------------------------------
def inject_raw_and_wait(tx_list: list[dict], label: str, expected_total: int) -> list[tuple[str, dict]]:
    r = redis_client()
    try:
        for tx in tx_list:
            xadd_raw(r, tx)
        info(f"{label}: {len(tx_list)} transacciones inyectadas en {STREAM_RAW}")
    finally:
        r.close()
    return wait_for_action_count(expected_total)


# ---------------------------------------------------------------------------
# Fases del test
# ---------------------------------------------------------------------------
async def main_async() -> int:
    print("=" * 70)
    print("  TEST E2E · Nivel 3, Paso 2 · DLQ + Optimización de Modelo (DeepSeek)")
    print("=" * 70)
    print(f"CMD_DB_URL = {CMD_DB_URL}")
    print(f"REDIS_URL  = {REDIS_URL}")
    print(f"DLQ stream = {STREAM_DLQ}  |  DLQ_MAX_RETRIES = {DLQ_MAX_RETRIES}")
    print(f"CB state key = {CB_STATE_KEY}  |  Transacciones válidas esperadas = {TOTAL_VALID}")

    cleanup()

    # --- Fase 1: 3 transacciones válidas -> cloud (DeepSeek) -> PostgreSQL ---
    title("[1/7] Inyectar 3 transacciones válidas (enrutamiento: cloud/OpenRouter DeepSeek)")
    valids_1 = [build_valid(i) for i in range(3)]
    msgs = inject_raw_and_wait(valids_1, "Válidas (fase 1)", 3)
    local, cloud, detalle = summarize_action_routes(msgs)
    for d in detalle:
        info(f"  tx={d[0]} target={d[1]} source={d[2]} corr={d[3]}")
    if cloud < 3:
        fail(f"Esperaban al menos 3 rutas cloud; obtuvo local={local}, cloud={cloud}")
    else:
        ok(f"3 válidas enrutadas a cloud/OpenRouter: local={local}, cloud={cloud}")

    # --- Fase 2: Prueba de Poison Pill ---
    title("[2/7] Prueba de Poison Pill: transacción malformada en transactions:enrichment")
    poison = build_poison_pill()
    poison_msg_id = xadd_enrichment(poison)
    info(f"Poison pill inyectado en {STREAM_ENRICHMENT} (id={poison_msg_id[:12]}...)")

    # Esperar a que aparezca en DLQ (tras 3 reintentos).
    dlq_msgs = wait_for_dlq_count(1, timeout_s=90.0)
    if len(dlq_msgs) < 1:
        fail(f"Esperaban al menos 1 mensaje en DLQ; obtuvo {len(dlq_msgs)}")
    else:
        dlq_id, dlq_fields = dlq_msgs[0]
        dlq_reason = dlq_fields.get("dlq_reason", "?")
        dlq_error = dlq_fields.get("dlq_error", "?")
        dlq_retry = dlq_fields.get("retry_count", "?")
        ok(f"Mensaje en DLQ: id={dlq_id[:12]}... dlq_reason={dlq_reason} retry_count={dlq_retry}")
        info(f"  Error DLQ: {dlq_error[:100]}")
        if dlq_reason != "Max retries exceeded":
            fail(f"Esperaban dlq_reason='Max retries exceeded', obtuvo '{dlq_reason}'")

    # Verificar reintentos en el stream de enriquecimiento.
    enrich_msgs = xrange_stream(STREAM_ENRICHMENT)
    retry_counts = []
    for _sid, f in enrich_msgs:
        rc = f.get("retry_count", "?")
        retry_counts.append(rc)
    info(f"retry_counts observados en {STREAM_ENRICHMENT}: {retry_counts}")
    expected_retries = ["1", "2", "3"]
    for rc in expected_retries:
        if rc in retry_counts:
            ok(f"retry_count={rc} observado (reintento {rc})")
        else:
            fail(f"Esperaban retry_count={rc} en {STREAM_ENRICHMENT}")

    # --- Fase 3: Prueba de No-Bloqueo ---
    title("[3/7] Prueba de No-Bloqueo: 2 transacciones válidas tras el poison pill")
    valids_2 = [build_valid(10 + i) for i in range(2)]
    msgs2 = inject_raw_and_wait(valids_2, "Válidas (fase 2)", 5)
    local2, cloud2, detalle2 = summarize_action_routes(msgs2)
    for d in detalle2:
        info(f"  tx={d[0]} target={d[1]} source={d[2]} corr={d[3]}")
    nuevas = detalle2[3:]  # las 2 últimas
    nuevas_cloud = sum(1 for d in nuevas if d[1] == "cloud")
    info(f"Transacciones tras poison pill: local={local2}, cloud={cloud2}")
    if nuevas_cloud < 2:
        fail(f"Esperaban 2 rutas cloud tras el poison pill; obtuvo {nuevas_cloud}")
    else:
        ok("Las 2 transacciones tras el poison pill se procesaron sin bloqueo (no-bloqueo verificado)")

    # --- Fase 4: Verificar persistencia en PostgreSQL ---
    title("[4/7] Verificar persistencia en PostgreSQL (5 transacciones)")
    count = count_in_db()
    ok(f"Transacciones en postgres-cmd: {count} (esperadas {TOTAL_EN_DB})")
    if count != TOTAL_EN_DB:
        fail(f"Esperaban {TOTAL_EN_DB} transacciones en postgres-cmd; obtuvo {count}")

    # --- Fase 5: Verificar DLQ ---
    title("[5/7] Verificar DLQ (debe tener exactamente 1 mensaje)")
    dlq_msgs = xrange_stream(STREAM_DLQ)
    ok(f"Mensajes en DLQ: {len(dlq_msgs)} (esperado 1)")
    if len(dlq_msgs) != 1:
        fail(f"Esperaban 1 mensaje en DLQ; obtuvo {len(dlq_msgs)}")

    # --- Resumen final ---
    title("[6/7] Resumen final de rutas (todas las transacciones procesadas)")
    msgs_all = xrange_stream(STREAM_ACTION)
    local_all, cloud_all, detalle_all = summarize_action_routes(msgs_all)
    print(f"  Total procesadas en transactions:action: {len(detalle_all)}")
    print(f"  Rutas local (Ollama): {local_all}")
    print(f"  Rutas cloud (OpenRouter DeepSeek): {cloud_all}")
    print(f"  Mensajes en DLQ ({STREAM_DLQ}): {len(xrange_stream(STREAM_DLQ))}")
    print(f"  Transacciones en postgres-cmd: {count_in_db()}")
    print(f"  Estado final del CB (cb:state:openrouter): {read_cb_state()}")
    for d in detalle_all:
        print(f"    tx={d[0]} target={d[1]} source={d[2]} corr={d[3]}")
    dlq_final = xrange_stream(STREAM_DLQ)
    for _sid, f in dlq_final:
        print(f"    DLQ tx={f.get('transaction_id','')[:8]} reason={f.get('dlq_reason','?')} retries={f.get('retry_count','?')}")

    # --- Reporte final ---
    title("[FINAL] Resultado del test E2E Nivel 3, Paso 2")
    print(f"  Total procesadas: {len(detalle_all)}")
    print(f"  Rutas local (Ollama): {local_all}")
    print(f"  Rutas cloud (OpenRouter DeepSeek): {cloud_all}")
    print(f"  Mensajes en DLQ: {len(dlq_final)}")
    print(f"  Transacciones en postgres-cmd: {count_in_db()}")
    print(f"  CB final: {read_cb_state()}")

    if FAILURES:
        print("\n❌ TEST FALLIDO")
        for item in FAILURES:
            print(f"    - {item}")
        return 1

    print("\n✅ VALIDACIÓN E2E NIVEL 3 PASO 2 COMPLETADA")
    print(f"   - Rutas: local(Ollama)={local_all}, cloud(OpenRouter DeepSeek)={cloud_all}, total={len(detalle_all)}")
    print(f"   - Mensajes en DLQ: {len(dlq_final)} (debe ser 1)")
    print(f"   - Transacciones en postgres-cmd: {count_in_db()} (debe ser 5)")
    print(f"   - CB de OpenRouter: {read_cb_state()}")
    return 0


def main() -> int:
    return asyncio.run(main_async())


if __name__ == "__main__":
    sys.exit(main())
