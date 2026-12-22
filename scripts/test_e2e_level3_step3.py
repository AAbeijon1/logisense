#!/usr/bin/env python
"""Test E2E · Nivel 3, Paso 3 · Auto-Remediación Agéntica (Self-Healing Pipeline).

Valida el ciclo completo de curación de la DLQ:

    1. Transacciones válidas -> cloud/OpenRouter -> PostgreSQL
    2. Poison pill en transactions:enrichment -> analista falla (3 reintentos)
       -> transactions:dlq
    3. agent-remediator lee DLQ -> llama al LLM (deepseek-v4.1-flash)
       -> recibe JSON corregido -> reinyecta en transactions:raw con
          x-remediated=true y remediation_count=1
    4. Router lee raw (x-remediated=true, omite validación estricta)
       -> enrichment -> analista -> action -> PostgreSQL
    5. Prueba de límite: mensaje con remediation_count>=2 en DLQ
       -> transactions:dlq-final (alerta humana)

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
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

STREAM_RAW = "transactions:raw"
STREAM_ENRICHMENT = "transactions:enrichment"
STREAM_ACTION = "transactions:action"
STREAM_DLQ = "transactions:dlq"
STREAM_DLQ_FINAL = "transactions:dlq-final"

CB_STATE_KEY = "cb:state:openrouter"
CB_FAILURES_KEY = "cb:failures"

DLQ_MAX_RETRIES = int(os.getenv("DLQ_MAX_RETRIES", "3"))
REMEDIATION_MAX_ATTEMPTS = int(os.getenv("REMEDIATION_MAX_ATTEMPTS", "2"))

ROUTER_GROUP = "router-group"
ANALYST_GROUP = "analyst-group"
ACTION_GROUP = "action-group"
REMEDIATOR_GROUP = "remediator-group"

TOTAL_EN_DB = 3  # 2 válidas iniciales + 1 remediada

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
    title("[0/8] Limpieza inicial (streams, tablas, claves CB y grupos de consumo)")
    run_sql(CMD_DB_URL, ["TRUNCATE TABLE transactions RESTART IDENTITY CASCADE;"], "postgres-cmd")
    r = redis_client()
    try:
        for s in (STREAM_RAW, STREAM_ENRICHMENT, STREAM_ACTION, STREAM_DLQ, STREAM_DLQ_FINAL):
            r.delete(s)
        for stream, group in (
            (STREAM_RAW, ROUTER_GROUP),
            (STREAM_ENRICHMENT, ANALYST_GROUP),
            (STREAM_ACTION, ACTION_GROUP),
            (STREAM_DLQ, ANALYST_GROUP),
            (STREAM_DLQ, REMEDIATOR_GROUP),
            (STREAM_DLQ_FINAL, REMEDIATOR_GROUP),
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


def xadd_dlq(fields: dict) -> str:
    """Inyecta directamente en transactions:dlq."""
    r = redis_client()
    try:
        return r.xadd(STREAM_DLQ, fields)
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


def pending_count(stream: str, group: str) -> int:
    """Devuelve el número de mensajes realmente pendientes (no XACKeados)
    para un consumer group en un stream. Redis Streams no elimina mensajes
    XACKeados del stream, por lo que xrange no sirve para esto."""
    r = redis_client()
    try:
        info_pending = r.xpending(stream, group)
        return int(info_pending.get("pending", 0))
    except ResponseError:
        return 0
    finally:
        r.close()


def wait_for_count(stream: str, expected: int, timeout_s: float = 90.0) -> list[tuple[str, dict]]:
    """Espera hasta que haya al menos `expected` mensajes en `stream`."""
    r = redis_client()
    deadline = time.monotonic() + timeout_s
    try:
        while time.monotonic() < deadline:
            msgs = r.xrange(stream, "-", "+")
            if len(msgs) >= expected:
                return msgs
            time.sleep(0.5)
        return r.xrange(stream, "-", "+")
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
# Inyección + espera
# ---------------------------------------------------------------------------
def inject_raw_and_wait(tx_list: list[dict], label: str, expected_total: int) -> list[tuple[str, dict]]:
    r = redis_client()
    try:
        for tx in tx_list:
            xadd_raw(r, tx)
        info(f"{label}: {len(tx_list)} transacciones inyectadas en {STREAM_RAW}")
    finally:
        r.close()
    return wait_for_count(STREAM_ACTION, expected_total)


# ---------------------------------------------------------------------------
# Fases del test
# ---------------------------------------------------------------------------
async def main_async() -> int:
    print("=" * 70)
    print("  TEST E2E · Nivel 3, Paso 3 · Auto-Remediación Agéntica (Self-Healing)")
    print("=" * 70)
    print(f"CMD_DB_URL = {CMD_DB_URL}")
    print(f"REDIS_URL  = {REDIS_URL}")
    print(f"DLQ stream = {STREAM_DLQ}  |  DLQ-Final = {STREAM_DLQ_FINAL}")
    print(f"DLQ_MAX_RETRIES = {DLQ_MAX_RETRIES}  |  REMEDIATION_MAX_ATTEMPTS = {REMEDIATION_MAX_ATTEMPTS}")
    print(f"Transacciones esperadas en PostgreSQL = {TOTAL_EN_DB}")

    cleanup()

    # --- Fase 1: 2 transacciones válidas -> cloud -> PostgreSQL ---
    title("[1/8] Inyectar 2 transacciones válidas (enrutamiento: cloud/OpenRouter DeepSeek)")
    valids_1 = [build_valid(i) for i in range(2)]
    msgs = inject_raw_and_wait(valids_1, "Válidas (fase 1)", 2)
    local, cloud, detalle = summarize_action_routes(msgs)
    for d in detalle:
        info(f"  tx={d[0]} target={d[1]} source={d[2]} corr={d[3]}")
    if cloud < 2:
        fail(f"Esperaban al menos 2 rutas cloud; obtuvo local={local}, cloud={cloud}")
    else:
        ok(f"2 válidas enrutadas a cloud/OpenRouter: local={local}, cloud={cloud}")

    count_db = count_in_db()
    ok(f"Transacciones en postgres-cmd tras fase 1: {count_db} (esperadas 2)")
    if count_db != 2:
        fail(f"Esperaban 2 transacciones en postgres-cmd; obtuvo {count_db}")

    # --- Fase 2: Poison Pill -> DLQ ---
    title("[2/8] Prueba de Poison Pill: transacción malformada en transactions:enrichment")
    poison = build_poison_pill()
    poison_msg_id = xadd_enrichment(poison)
    info(f"Poison pill inyectado en {STREAM_ENRICHMENT} (id={poison_msg_id[:12]}...)")

    # Esperar a que aparezca en DLQ (tras 3 reintentos del analista).
    dlq_msgs = wait_for_count(STREAM_DLQ, 1, timeout_s=90.0)
    if len(dlq_msgs) < 1:
        fail(f"Esperaban al menos 1 mensaje en DLQ; obtuvo {len(dlq_msgs)}")
    else:
        dlq_id, dlq_fields = dlq_msgs[0]
        dlq_reason = dlq_fields.get("dlq_reason", "?")
        dlq_error = dlq_fields.get("dlq_error", "?")
        dlq_retry = dlq_fields.get("retry_count", "?")
        ok(f"Mensaje en DLQ: id={dlq_id[:12]}... dlq_reason={dlq_reason} retry_count={dlq_retry}")
        info(f"  Error DLQ: {dlq_error[:120]}")
        if dlq_reason != "Max retries exceeded":
            fail(f"Esperaban dlq_reason='Max retries exceeded', obtuvo '{dlq_reason}'")

    # Verificar reintentos en enrichment.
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

    # --- Fase 3: Remediator cura el poison pill ---
    title("[3/8] Auto-remediación: agent-remediator lee DLQ y repara con el LLM")

    # Esperar a que el remediator reinyecte en raw con x-remediated=true.
    raw_msgs = wait_for_count(STREAM_RAW, 1, timeout_s=120.0)  # puede tardar (llamada al LLM)
    remediated_found = False
    remediated_tx_id = None
    for _sid, f in raw_msgs:
        if f.get("x-remediated", "").lower() == "true":
            remediated_found = True
            remediated_tx_id = f.get("transaction_id", "")
            remediation_count = f.get("remediation_count", "?")
            info(f"Mensaje remediado en {STREAM_RAW}: tx={remediated_tx_id[:8]}...")
            info(f"  x-remediated=true, remediation_count={remediation_count}")
            info(f"  transaction_id={f.get('transaction_id','')[:8]}")
            info(f"  store_id={f.get('store_id','')}, product_id={f.get('product_id','')}")
            info(f"  quantity={f.get('quantity','')}, unit_price={f.get('unit_price','')}")
            break

    if not remediated_found:
        fail(f"No se encontró mensaje con x-remediated=true en {STREAM_RAW}")
    else:
        ok("agent-remediator reinyectó mensaje remediado en transactions:raw")

    # Verificar que el mensaje remediado fluya hasta PostgreSQL.
    # Esperar a que aparezca en action y luego en DB.
    action_msgs = wait_for_count(STREAM_ACTION, 3, timeout_s=60.0)
    local3, cloud3, detalle3 = summarize_action_routes(action_msgs)
    remediated_in_action = False
    for _sid, f in action_msgs:
        if f.get("x-remediated", "").lower() == "true":
            remediated_in_action = True
            info(f"Mensaje remediado en {STREAM_ACTION}: tx={f.get('transaction_id','')[:8]}... target={f.get('x-routing-target','?')}")
            break

    if not remediated_in_action:
        fail(f"No se encontró mensaje remediado en {STREAM_ACTION}")
    else:
        ok("Mensaje remediado fluyó hasta transactions:action")

    count_db = count_in_db()
    ok(f"Transacciones en postgres-cmd tras remediación: {count_db} (esperadas 3)")
    if count_db != 3:
        fail(f"Esperaban 3 transacciones en postgres-cmd; obtuvo {count_db}")

    # Verificar que el DLQ quedó vacía (el mensaje remediado fue XACKeado).
    dlq_pending = pending_count(STREAM_DLQ, REMEDIATOR_GROUP)
    ok(f"Mensajes pendientes en DLQ tras remediación: {dlq_pending} (esperado 0)")
    if dlq_pending != 0:
        fail(f"Esperaban 0 mensajes pendientes en DLQ; obtuvo {dlq_pending}")

    # --- Fase 4: Prueba de Límite (DLQ-Final) ---
    title("[4/8] Prueba de Límite: mensaje irreparable va a transactions:dlq-final")

    # Inyectar directamente en DLQ con remediation_count >= 2 (límite alcanzado).
    limite_msg = {
        "transaction_id": str(uuid.uuid4()),
        "store_id": "TIENDA-LIMITE",
        "product_id": "PROD-LIMITE",
        "quantity": "texto_corrupto_no_numerico",  # imposible de arreglar sin contexto
        "unit_price": "tambien_corrupto",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "correlation_id": str(uuid.uuid4()),
        "x-routing-target": "cloud",
        "dlq_reason": "Mensaje irreparable para prueba de límite",
        "dlq_error": "ValorError: quantity y unit_price no son numéricos",
        "remediation_count": str(REMEDIATION_MAX_ATTEMPTS),  # ya en el límite
        "source_stream": "test-limite",
        "source_id": "test-limite-001",
    }
    limite_msg_id = xadd_dlq(limite_msg)
    info(f"Mensaje de límite inyectado en {STREAM_DLQ} (id={limite_msg_id[:12]}..., remediation_count={REMEDIATION_MAX_ATTEMPTS})")

    # Esperar a que aparezca en dlq-final.
    dlq_final_msgs = wait_for_count(STREAM_DLQ_FINAL, 1, timeout_s=60.0)
    if len(dlq_final_msgs) < 1:
        fail(f"Esperaban al menos 1 mensaje en DLQ-Final; obtuvo {len(dlq_final_msgs)}")
    else:
        dlqf_id, dlqf_fields = dlq_final_msgs[0]
        dlqf_reason = dlqf_fields.get("dlq_final_reason", "?")
        ok(f"Mensaje en DLQ-Final: id={dlqf_id[:12]}... reason={dlqf_reason}")
        info(f"  transaction_id={dlqf_fields.get('transaction_id','')[:8]}")
        info(f"  source_stream={dlqf_fields.get('source_stream','?')}")

    # Verificar que el DLQ quedó vacía tras procesar el mensaje de límite.
    dlq_pending2 = pending_count(STREAM_DLQ, REMEDIATOR_GROUP)
    ok(f"Mensajes pendientes en DLQ tras prueba de límite: {dlq_pending2} (esperado 0)")
    if dlq_pending2 != 0:
        fail(f"Esperaban 0 mensajes pendientes en DLQ; obtuvo {dlq_pending2}")

    # --- Resumen final ---
    title("[5/8] Resumen final del pipeline de auto-remediación")
    msgs_all = xrange_stream(STREAM_ACTION)
    local_all, cloud_all, detalle_all = summarize_action_routes(msgs_all)
    print(f"  Total procesadas en transactions:action: {len(detalle_all)}")
    print(f"  Rutas local (Ollama): {local_all}")
    print(f"  Rutas cloud (OpenRouter DeepSeek): {cloud_all}")
    print(f"  Mensajes pendientes en DLQ ({STREAM_DLQ}): {pending_count(STREAM_DLQ, REMEDIATOR_GROUP)} (esperado 0)")
    print(f"  Mensajes en DLQ-Final ({STREAM_DLQ_FINAL}): {len(xrange_stream(STREAM_DLQ_FINAL))} (esperado 1)")
    print(f"  Transacciones en postgres-cmd: {count_in_db()} (esperado {TOTAL_EN_DB})")
    print(f"  Estado final del CB (cb:state:openrouter): {read_cb_state()}")
    for d in detalle_all:
        rem = f" [remediado]" if d and len(d) > 4 else ""
        print(f"    tx={d[0]} target={d[1]} source={d[2]} corr={d[3]}")
    dlq_final_all = xrange_stream(STREAM_DLQ_FINAL)
    for _sid, f in dlq_final_all:
        print(f"    DLQ-FINAL tx={f.get('transaction_id','')[:8]} reason={f.get('dlq_final_reason','?')}")

    # --- Reporte final ---
    title("[FINAL] Resultado del test E2E Nivel 3, Paso 3")
    print(f"  Total procesadas: {len(detalle_all)}")
    print(f"  Rutas local (Ollama): {local_all}")
    print(f"  Rutas cloud (OpenRouter DeepSeek): {cloud_all}")
    print(f"  Mensajes pendientes en DLQ: {pending_count(STREAM_DLQ, REMEDIATOR_GROUP)} (debe ser 0)")
    print(f"  Mensajes en DLQ-Final: {len(dlq_final_all)} (debe ser 1)")
    print(f"  Transacciones en postgres-cmd: {count_in_db()} (debe ser 3)")
    print(f"  CB final: {read_cb_state()}")

    if FAILURES:
        print("\n❌ TEST FALLIDO")
        for item in FAILURES:
            print(f"    - {item}")
        return 1

    print("\n✅ VALIDACIÓN E2E NIVEL 3 PASO 3 COMPLETADA")
    print(f"   - Rutas: local(Ollama)={local_all}, cloud(OpenRouter DeepSeek)={cloud_all}, total={len(detalle_all)}")
    print(f"   - Mensajes pendientes en DLQ: {pending_count(STREAM_DLQ, REMEDIATOR_GROUP)} (debe ser 0)")
    print(f"   - Mensajes en DLQ-Final: {len(dlq_final_all)} (debe ser 1)")
    print(f"   - Transacciones en postgres-cmd: {count_in_db()} (debe ser 3)")
    print(f"   - CB de OpenRouter: {read_cb_state()}")
    return 0


def main() -> int:
    return asyncio.run(main_async())


if __name__ == "__main__":
    sys.exit(main())
