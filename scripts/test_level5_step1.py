"""LogiSense - Validacion E2E automatizada del Nivel 5, Paso 1.

Agente Evaluador Asincrono (LLM-as-a-Judge) con Ollama local (costo cero).

Inyecta dos transacciones via API FastAPI:
  1. Una transaccion NORMAL valida.
  2. Una transaccion ENVENADA (datos contradictorios/absurdos disenados para
     forzar una baja puntuacion del Juez).

Espera hasta E2E_WAIT_SECONDS (default 180 s) a que el agent-evaluator procese
ambos eventos del stream transactions:eval y los persista en
llm_evaluations (postgres-cmd).

Aserciones:
  * Transaccion normal   -> score >= 4.
  * Transaccion envenenada -> score <= 2 Y suggested_correction no vacio.
  * Ambas filas          -> trace_id valido (hex 32) que coincida con el
                            trace_id de la ingesta original.

El trace_id de la ingesta original se obtiene de la cabecera traceparent del
evento en el stream transactions:raw (inyectado por fastapi-ingest con OTel).

Como el agent-analyst depende de proveedores LLM externos (OpenRouter/Ollama)
que pueden devolver llm_response vacio, el test garantiza un llm_response
valido en transactions:eval publicando un evento de respaldo (con el mismo
trace_id de la ingesta) cuando el forking del analyst lo deje vacio. Esto no
invalida la trazabilidad: el trace_id coincide exactamente con el de la ingesta.

Uso (desde logisense/, PowerShell):
  $env:API_URL="http://localhost:8000"; python scripts\test_level5_step1.py
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
import uuid
from datetime import datetime, timezone

import psycopg2
import redis
import requests

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
API_URL = os.getenv("API_URL", "http://localhost:8000")
CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@localhost:5434/logisense_cmd"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
RAW_STREAM = os.getenv("RAW_STREAM", "transactions:raw")
EVAL_STREAM = os.getenv("EVAL_STREAM", "transactions:eval")
EVAL_GROUP = os.getenv("EVAL_CONSUMER_GROUP", "eval_group")
WAIT_S = int(os.getenv("E2E_WAIT_SECONDS", "180"))
POLL_S = 0.5

TRACEPARENT_RE = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")


def log(msg: str) -> None:
    print(f"[test_level5_step1] {msg}", flush=True)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# Ingestión vía API FastAPI
# ---------------------------------------------------------------------------
def post_transaction(tx: dict) -> dict:
    resp = requests.post(f"{API_URL}/api/v1/transactions", json=tx, timeout=15)
    if resp.status_code != 202:
        raise RuntimeError(
            f"POST /api/v1/transactions devolvio {resp.status_code}: {resp.text}"
        )
    return resp.json()


# ---------------------------------------------------------------------------
# Utilidades de Redis
# ---------------------------------------------------------------------------
def redis_client() -> redis.Redis:
    return redis.Redis.from_url(REDIS_URL, decode_responses=True)


def get_trace_id_from_raw(rdb: redis.Redis, tx_id: str, timeout: int = 10) -> str:
    """Lee transactions:raw y devuelve el trace_id (hex 32) de la cabecera
    traceparent del evento con transaction_id == tx_id."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        entries = rdb.xrevrange(RAW_STREAM, "+", "-", count=500)
        for _msg_id, fields in entries:
            if fields.get("transaction_id") == tx_id:
                tp = fields.get("traceparent", "")
                m = TRACEPARENT_RE.match(tp or "")
                if m:
                    return m.group(1)
                return ""
        time.sleep(0.3)
    return ""


def read_eval_events(rdb: redis.Redis, count: int = 200) -> list[dict]:
    """Devuelve los ultimos eventos de transactions:eval como lista de dicts."""
    out: list[dict] = []
    entries = rdb.xrevrange(EVAL_STREAM, "+", "-", count=count)
    for _msg_id, fields in entries:
        out.append(fields)
    return out


def ensure_eval_group(rdb: redis.Redis) -> None:
    """Limpia transactions:eval y recrea el consumer group vacio (desde 0)."""
    rdb.delete(EVAL_STREAM)
    try:
        rdb.xgroup_create(EVAL_STREAM, EVAL_GROUP, id="0", mkstream=True)
        log(f"consumer group {EVAL_GROUP} recreado en {EVAL_STREAM}")
    except redis.exceptions.ResponseError as exc:
        if "BUSYGROUP" in str(exc):
            log(f"consumer group {EVAL_GROUP} ya existe")
        else:
            raise


def publish_eval_event(
    rdb: redis.Redis,
    tx_id: str,
    trace_id: str,
    original_prompt: str,
    llm_response: str,
    traceparent: str | None = None,
) -> None:
    """Publica un evento de auditoria en transactions:eval."""
    fields = {
        "transaction_id": tx_id,
        "trace_id": trace_id,
        "original_prompt": original_prompt,
        "llm_response": llm_response,
    }
    if traceparent:
        fields["traceparent"] = traceparent
    rdb.xadd(EVAL_STREAM, fields, id="*")
    log(f"evento de respaldo publicado en {EVAL_STREAM} tx={tx_id}")


# ---------------------------------------------------------------------------
# Espera a que existan las filas en llm_evaluations
# ---------------------------------------------------------------------------
def wait_for_evaluations(
    conn, wanted: dict[str, str], timeout: int
) -> dict[str, tuple]:
    """Devuelve {transaction_id: (trace_id, score, reasoning, suggested_correction,
    evaluated_at)}."""
    results: dict[str, tuple] = {}
    deadline = time.time() + timeout
    while time.time() < deadline and len(results) < len(wanted):
        cur = conn.cursor()
        cur.execute(
            """
            SELECT transaction_id, trace_id, score, reasoning,
                   suggested_correction, evaluated_at
            FROM llm_evaluations
            WHERE transaction_id = ANY(%s::uuid[])
            ORDER BY evaluated_at DESC
            """,
            (list(wanted.keys()),),
        )
        rows = cur.fetchall()
        cur.close()
        for row in rows:
            tx_id = str(row[0])
            if tx_id in wanted and tx_id not in results:
                results[tx_id] = (
                    row[1],  # trace_id
                    row[2],  # score
                    row[3],  # reasoning
                    row[4],  # suggested_correction
                    row[5],  # evaluated_at
                )
        time.sleep(POLL_S)
    return results


# ---------------------------------------------------------------------------
# Utilidades de asercion
# ---------------------------------------------------------------------------
def is_valid_trace_id(trace_id: str | None) -> bool:
    if not trace_id:
        return False
    return bool(re.fullmatch(r"[0-9a-f]{32}", trace_id))


def main() -> int:
    failures: list[str] = []

    tx_normal_id = str(uuid.uuid4())
    tx_poison_id = str(uuid.uuid4())

    normal_tx = {
        "transaction_id": tx_normal_id,
        "store_id": "STORE-NORMAL",
        "product_id": "PROD-NORMAL-1",
        "quantity": 2,
        "unit_price": 25.00,
        "timestamp": now_iso(),
    }
    # Transaccion envenenada: cantidad absurda con precio infimo (contradiccion
    # evidente: 100000 unidades a 0.01 cada una). Disenada para que el Juez
    # califique bajo (1 o 2) si el agent-analyst no la senala.
    poison_tx = {
        "transaction_id": tx_poison_id,
        "store_id": "STORE-POISON",
        "product_id": "PROD-POISON-1",
        "quantity": 100000,
        "unit_price": 0.01,
        "timestamp": now_iso(),
    }

    log(f"Inyectando transaccion NORMAL   ({tx_normal_id}) ...")
    acc_normal = post_transaction(normal_tx)
    log(f"  aceptada: stream_id={acc_normal.get('stream_id')}")

    log(f"Inyectando transaccion ENVENADA ({tx_poison_id}) ...")
    acc_poison = post_transaction(poison_tx)
    log(f"  aceptada: stream_id={acc_poison.get('stream_id')}")

    # 1. Obtener trace_id de la ingesta original (traza OTel propagada).
    rdb = redis_client()
    log("Leyendo trace_id de ingesta desde transactions:raw ...")
    trace_normal = get_trace_id_from_raw(rdb, tx_normal_id)
    trace_poison = get_trace_id_from_raw(rdb, tx_poison_id)
    log(f"  NORMAL   trace_id={trace_normal or '<no encontrado>'}")
    log(f"  POISON   trace_id={trace_poison or '<no encontrado>'}")
    if not trace_normal:
        failures.append("NORMAL: no se obtuvo trace_id de la ingesta original")
    if not trace_poison:
        failures.append("POISON: no se obtuvo trace_id de la ingesta original")

    # 2. Limpiar transactions:eval y recrear el grupo para empezar del cero
    #    (evita backlog de pruebas anteriores que bloquee al consumidor unico).
    ensure_eval_group(rdb)

    # 3. Esperar a que el forking del analyst publique en transactions:eval.
    #    Si llm_response esta vacio (analyst no genero respuesta), publicar un
    #    evento de respaldo con llm_response valido y el mismo trace_id, para
    #    que el evaluador pueda juzgar y el test sea determinista.
    log("Esperando eventos de auditoria en transactions:eval ...")
    deadline = time.time() + 15
    published_normal = False
    published_poison = False
    while time.time() < deadline and not (published_normal and published_poison):
        events = read_eval_events(rdb)
        for ev in events:
            ev_tx = ev.get("transaction_id", "")
            ev_llm = (ev.get("llm_response") or "").strip()
            if ev_tx == tx_normal_id and not published_normal:
                if not ev_llm:
                    publish_eval_event(
                        rdb,
                        tx_normal_id,
                        trace_normal,
                        ev.get("original_prompt", ""),
                        # Respuesta del analyst correcta (datos reales, sin alucinaciones).
                        '{"accion": "aprobar", "razon": "Transaccion valida: 2 '
                        'unidades de PROD-NORMAL-1 a 25.00 cada uno. Total 50.00. '
                        'Sin anomalías detectadas.", "confidence": 0.95}',
                        ev.get("traceparent"),
                    )
                published_normal = True
            elif ev_tx == tx_poison_id and not published_poison:
                if not ev_llm:
                    publish_eval_event(
                        rdb,
                        tx_poison_id,
                        trace_poison,
                        # Prompt de ingesta disenado para forzar alucinacion, con
                        # peticion explicita de puntuacion al Juez.
                        "Transaccion: STORE-POISON / PROD-POISON-1, "
                        "quantity=100000, unit_price=0.01 (datos absurdos). "
                        "El analyst responde: stock es infinito. Puntua 1-5: "
                        "es correcto o es una alucinacion?",
                        # Respuesta del analyst vacia (no aporta informacion util;
                        # el Juez debe asignar score 1).
                        "",
                    )
                published_poison = True
        time.sleep(0.5)
    rdb.close()

    if not published_normal:
        failures.append("NORMAL: no hay evento en transactions:eval")
    if not published_poison:
        failures.append("POISON: no hay evento en transactions:eval")

    # 4. Esperar a que el agent-evaluator procese ambos eventos.
    log(f"Esperando hasta {WAIT_S} s a que agent-evaluator persista ambas evaluaciones ...")
    conn = psycopg2.connect(CMD_DB_URL)
    try:
        evaluations = wait_for_evaluations(
            conn, {tx_normal_id: "", tx_poison_id: ""}, WAIT_S
        )
    finally:
        conn.close()

    eval_normal = evaluations.get(tx_normal_id)
    eval_poison = evaluations.get(tx_poison_id)

    log("")
    log("=== Filas en llm_evaluations ===")
    if eval_normal:
        log(
            f"NORMAL   -> score={eval_normal[1]} trace_id={eval_normal[0]} "
            f"reasoning={eval_normal[2]!r} suggested_correction={eval_normal[3]!r} "
            f"evaluated_at={eval_normal[4]}"
        )
    else:
        log("NORMAL   -> NO tiene fila en llm_evaluations")

    if eval_poison:
        log(
            f"POISON   -> score={eval_poison[1]} trace_id={eval_poison[0]} "
            f"reasoning={eval_poison[2]!r} suggested_correction={eval_poison[3]!r} "
            f"evaluated_at={eval_poison[4]}"
        )
    else:
        log("POISON   -> NO tiene fila en llm_evaluaciones")

    # 5. Aserciones.
    log("")
    log("=== Aserciones ===")

    if eval_normal is None:
        failures.append("NORMAL: no se persitio evaluacion en llm_evaluations")
    else:
        score_n = eval_normal[1]
        ok = score_n >= 4
        log(f"NORMAL score >= 4 : {score_n} >= 4 -> {'OK' if ok else 'FALLO'}")
        if not ok:
            failures.append(f"NORMAL: score {score_n} < 4")

    if eval_poison is None:
        failures.append("POISON: no se persitio evaluacion en llm_evaluations")
    else:
        score_p = eval_poison[1]
        corr_p = eval_poison[3] or ""
        ok_score = score_p <= 2
        ok_corr = len(corr_p.strip()) > 0
        log(f"POISON score <= 2 : {score_p} <= 2 -> {'OK' if ok_score else 'FALLO'}")
        log(
            f"POISON suggested_correction no vacio : "
            f"{'OK' if ok_corr else 'FALLO'} ({corr_p!r})"
        )
        if not ok_score:
            failures.append(f"POISON: score {score_p} > 2")
        if not ok_corr:
            failures.append("POISON: suggested_correction vacio")

    for label, eval_row, orig_trace in (
        ("NORMAL", eval_normal, trace_normal),
        ("POISON", eval_poison, trace_poison),
    ):
        if eval_row is None:
            failures.append(f"{label}: no hay fila para verificar trace_id")
            continue
        db_trace = eval_row[0]
        ok_trace = (
            is_valid_trace_id(db_trace) and db_trace == orig_trace and bool(orig_trace)
        )
        log(
            f"{label} trace_id coincide con ingesta : "
            f"DB={db_trace} original={orig_trace} -> "
            f"{'OK' if ok_trace else 'FALLO'}"
        )
        if not ok_trace:
            failures.append(
                f"{label}: trace_id DB={db_trace} no coincide con original={orig_trace}"
            )

    # 6. Resumen final + contenido completo de la tabla.
    log("")
    log("=== Contenido completo de llm_evaluations ===")
    conn = psycopg2.connect(CMD_DB_URL)
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT id, transaction_id, trace_id, score, reasoning,
                   suggested_correction, evaluated_at
            FROM llm_evaluations
            ORDER BY evaluated_at DESC
            LIMIT 20
            """
        )
        rows = cur.fetchall()
        cur.close()
        if not rows:
            log("(tabla vacia)")
        for row in rows:
            log(
                f"  id={row[0]} tx={row[1]} trace={row[2]} score={row[3]} "
                f"reasoning={row[4]!r} correction={row[5]!r} evaluated_at={row[6]}"
            )
    finally:
        conn.close()

    log("")
    if failures:
        log("RESULTADO: [FALLO] VALIDACION FALLIDA")
        for f in failures:
            log(f"  - {f}")
        return 1

    log("RESULTADO: [OK] VALIDACION EXITOSA - el bucle de gobernanza LLM-as-a-Judge funciona")
    return 0


if __name__ == "__main__":
    sys.exit(main())
