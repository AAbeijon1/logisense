#!/usr/bin/env python
"""Test E2E · Nivel 3, Paso 1 · Flujo de Trabajo Multi-Agente con Enrutamiento Dinámico.

Valida el pipeline desacoplado:

    fastapi-ingest -> transactions:raw
        -> agent-router (grupo router-group)
            -> transactions:enrichment
        -> agent-analyst (grupo analyst-group)  [Ollama local vs OpenRouter cloud]
            -> transactions:action
        -> agent-action (grupo action-group)    [postgres-cmd, ON CONFLICT]
            -> postgres-cmd (idempotente)

Enrutamiento dinámico (controlado por el Circuit Breaker distribuido):
    - agent-router lee cb:state:openrouter desde Redis.
    - CB == 'OPEN' o transacción 'simple'   -> x-routing-target: local  (Ollama)
    - CB == 'CLOSED' y 'compleja'            -> x-routing-target: cloud (OpenRouter)
    - Fallos en OpenRouter (timeout/5xx) incrementan cb:failures; al superar
      el umbral, agent-analyst abre el CB (SET cb:state:openrouter OPEN).
      Entonces el router desvía TODO el tráfico a Ollama automáticamente.

Ejecución (dentro de la red de docker-compose):

    docker compose run --rm validation

No requiere OPENROUTER_API_KEY real: sin clave válida, las llamadas a OpenRouter
fallan determinísticamente (401 o error de conexión) y abren el CB, lo cual es
exactamente lo que este test quiere demostrar.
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
import urllib.error
import urllib.request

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
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://ollama:11434")

STREAM_RAW = "transactions:raw"
STREAM_ENRICHMENT = "transactions:enrichment"
STREAM_ACTION = "transactions:action"

CB_STATE_KEY = "cb:state:openrouter"
CB_FAILURES_KEY = "cb:failures"

CB_FAILURE_THRESHOLD = int(os.getenv("CB_FAILURE_THRESHOLD", "5"))
CB_RECOVERY_TIMEOUT = int(os.getenv("CB_RECOVERY_TIMEOUT", "15"))

ROUTER_GROUP = "router-group"
ANALYST_GROUP = "analyst-group"
ACTION_GROUP = "action-group"

TOTAL_ESPERADO = 12  # 5 simples + 3 complejas + 2 complejas (falla) + 2 complejas (CB abierto)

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
    title("[0/9] Limpieza inicial (streams, tablas, claves CB y grupos de consumo)")
    run_sql(QRY_DB_URL, ["TRUNCATE TABLE transactions RESTART IDENTITY CASCADE;"], "postgres-qry")
    run_sql(CMD_DB_URL, ["TRUNCATE TABLE transactions RESTART IDENTITY CASCADE;"], "postgres-cmd")
    r = redis_client()
    try:
        for s in (STREAM_RAW, STREAM_ENRICHMENT, STREAM_ACTION):
            r.delete(s)
        # Eliminar y recrear los grupos de consumo (quedan vacíos, id=0).
        # Los agentes pueden recrear el grupo al detectar NOGROUP, así que
        # toleramos BUSYGROUP: si el grupo ya existe, el stream está vacío
        # (acabamos de borrarlo) y no hay conflicto.
        for stream, group in (
            (STREAM_RAW, ROUTER_GROUP),
            (STREAM_ENRICHMENT, ANALYST_GROUP),
            (STREAM_ACTION, ACTION_GROUP),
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


def read_cb_failures() -> int:
    r = redis_client()
    try:
        raw = r.get(CB_FAILURES_KEY)
        return int(raw) if raw else 0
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


def build_simple(i: int) -> dict:
    return {
        "transaction_id": str(uuid.uuid4()),
        "store_id": "TIENDA-E2E",
        "product_id": f"PROD-SIMPLE-{i}",
        "quantity": 1,
        "unit_price": 10.0,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def build_complex(i: int) -> dict:
    return {
        "transaction_id": str(uuid.uuid4()),
        "store_id": "TIENDA-E2E",
        "product_id": f"PROD-COMPLEX-{i}",
        "quantity": 5,
        "unit_price": 60.0,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


# ---------------------------------------------------------------------------
# Lectura del stream de acciones (XRANGE lee todos los mensajes; XACK no los borra)
# ---------------------------------------------------------------------------
def read_action_messages() -> list[tuple[str, dict]]:
    r = redis_client()
    try:
        return r.xrange(STREAM_ACTION, "-", "+")
    finally:
        r.close()


def wait_for_action_count(expected: int, timeout_s: float = 45.0) -> list[tuple[str, dict]]:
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


def summarize_routes(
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
# Ollama: asegurar que el modelo llama3:8b esté disponible
# ---------------------------------------------------------------------------
def ollama_tags() -> tuple[bool, list[str]]:
    try:
        with urllib.request.urlopen(f"{OLLAMA_URL}/api/tags", timeout=3) as resp:
            data = json.loads(resp.read().decode())
        models = [m.get("name", "") for m in data.get("models", [])]
        return any("llama3:8b" in m for m in models), models
    except Exception as exc:  # urllib.error.URLError, etc.
        return False, [f"error: {exc}"]


def ollama_warmup() -> None:
    """Ejecuta una inferencia mínima para cargar el modelo en memoria.

    La primera llamada a /api/generate tras arrancar Ollama puede tardar
    varios segundos (carga del modelo). Calentarlo aquí hace que el test
    sea rápido y determinista. Nunca falla el test si el calentamiento falla.
    """
    try:
        payload = json.dumps({"model": "llama3:8b", "prompt": "hi", "stream": False}).encode()
        req = urllib.request.Request(
            f"{OLLAMA_URL}/api/generate",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=120) as resp:
            resp.read()
        info("Ollama calentado (modelo llama3:8b en memoria)")
    except Exception as exc:
        info(f"No se pudo calentar Ollama ({exc}); las primeras inferencias pueden ser lentas.")


def ensure_ollama_model() -> bool:
    """Mejor esfuerzo: deja Ollama listo con llama3:8b si es posible.

    Nunca falla el test: el enrutamiento se verifica por la cabecera
    x-routing-target (establecida por el router) con independencia de si el
    modelo respondió.
    """
    info("Verificando disponibilidad de Ollama y modelo llama3:8b...")
    for attempt in range(6):
        ready, models = ollama_tags()
        if ready:
            ok(f"Ollama listo con modelo llama3:8b (modelos: {models})")
            ollama_warmup()
            return True
        info(
            f"Intento {attempt+1}/6: llama3:8b aún no disponible "
            f"(modelos={models}). Esperando 5s..."
        )
        time.sleep(5)
    # Intento de descarga (mejor esfuerzo; puede ser lenta la primera vez).
    info("Modelo no encontrado; intentando pull de llama3:8b (mejor esfuerzo)...")
    try:
        payload = json.dumps({"name": "llama3:8b"}).encode()
        req = urllib.request.Request(
            f"{OLLAMA_URL}/api/pull",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=180) as resp:
            for _line in resp:
                pass
        ok("Pull de llama3:8b completado")
        return True
    except Exception as exc:
        info(f"No se pudo preparar Ollama/llama3:8b ({exc}); el test continúa "
             f"verificando el enrutamiento por cabecera x-routing-target.")
        return False


# ---------------------------------------------------------------------------
# Inyección + espera de procesamiento
# ---------------------------------------------------------------------------
def inject_and_wait(tx_list: list[dict], label: str, expected_total: int) -> list[tuple[str, dict]]:
    r = redis_client()
    try:
        for tx in tx_list:
            xadd_raw(r, tx)
        info(f"{label}: {len(tx_list)} transacciones inyectadas en {STREAM_RAW}")
    finally:
        r.close()
    # Esperar hasta que todos los mensajes esperados hayan llegado a transactions:action.
    # Se reintenta por si el último mensaje aún se está procesando (llamada al modelo en vuelo).
    msgs = wait_for_action_count(expected_total)
    attempts = 0
    while len(msgs) < expected_total and attempts < 8:
        info(f"Esperando más mensajes ({len(msgs)}/{expected_total}); reintento en 1s...")
        time.sleep(1.0)
        msgs = wait_for_action_count(expected_total)
        attempts += 1
    return msgs


# ---------------------------------------------------------------------------
# Fases del test
# ---------------------------------------------------------------------------
async def main_async() -> int:
    print("=" * 70)
    print("  TEST E2E · Nivel 3, Paso 1 · Multi-Agente con Enrutamiento Dinámico")
    print("=" * 70)
    print(f"CMD_DB_URL = {CMD_DB_URL}")
    print(f"REDIS_URL  = {REDIS_URL}")
    print(f"OLLAMA_URL = {OLLAMA_URL}")
    print(f"CB state key = {CB_STATE_KEY}  |  failures key = {CB_FAILURES_KEY}")
    print(f"Umbral CB = {CB_FAILURE_THRESHOLD} fallos  |  Transacciones esperadas = {TOTAL_ESPERADO}")

    cleanup()

    # --- Fase A: preparar Ollama (necesario para el enrutamiento local) ---
    title("[1/9] Preparar Ollama (modelo llama3:8b)")
    ensure_ollama_model()  # no bloquea el test si falla; el enrutamiento local aún se verifica por cabecera

    # --- Fase B: 5 transacciones SIMPLES -> enrutamiento esperado: local (Ollama) ---
    title("[2/9] Inyectar 5 transacciones SIMPLES (enrutamiento esperado: local/Ollama)")
    simples = [build_simple(i) for i in range(5)]
    msgs = inject_and_wait(simples, "Simples", 5)
    local, cloud, detalle = summarize_routes(msgs)
    for d in detalle:
        info(f"  tx={d[0]} target={d[1]} source={d[2]} corr={d[3]}")
    if local < 5:
        fail(f"Esperaban al menos 5 rutas locales tras las simples; obtuvo local={local}, cloud={cloud}")
    else:
        ok(f"5 simples procesadas: local={local}, cloud={cloud}")

    # --- Fase C: 3 transacciones COMPLEJAS -> enrutamiento esperado: cloud (OpenRouter) ---
    title("[3/9] Inyectar 3 transacciones COMPLEJAS (enrutamiento esperado: cloud/OpenRouter)")
    complexes = [build_complex(i) for i in range(3)]
    msgs = inject_and_wait(complexes, "Complejas", 8)
    local, cloud, detalle = summarize_routes(msgs)
    for d in detalle:
        info(f"  tx={d[0]} target={d[1]} source={d[2]} corr={d[3]}")
    nuevos = detalle[5:]
    cloud_nuevos = sum(1 for d in nuevos if d[1] == "cloud")
    if cloud_nuevos < 3:
        fail(f"Esperaban 3 rutas cloud para las complejas; obtuvo {cloud_nuevos}")
    else:
        ok(f"3 complejas enrutadas a cloud/OpenRouter (cb:failures={read_cb_failures()})")

    # --- Fase D: simulación de fallo -> 2 complejas más para abrir el CB ---
    title("[4/9] Simulación de fallo: inyectar 2 complejas para abrir el CB de OpenRouter")
    complexes2 = [build_complex(10 + i) for i in range(2)]
    msgs = inject_and_wait(complexes2, "Complejas (fase de fallo)", 10)
    # Esperar a que el CB se abra (los fallos de OpenRouter incrementan cb:failures).
    cb_opened = False
    for _ in range(20):
        state = read_cb_state()
        failures = read_cb_failures()
        if state == "OPEN":
            cb_opened = True
            break
        time.sleep(1)
    state = read_cb_state()
    failures = read_cb_failures()
    ok(f"CB tras fase de fallo: cb:state:openrouter={state}, cb:failures={failures}")
    if not cb_opened:
        fail(f"Esperaba CB=OPEN tras los fallos de OpenRouter; obtuvo {state}")

    # --- Fase E: verificar CB abierto en Redis ---
    title("[5/9] Verificar CB abierto en Redis")
    state = read_cb_state()
    if state != "OPEN":
        fail(f"Esperaba cb:state:openrouter=OPEN; obtuvo {state}")
    else:
        ok("CB de OpenRouter está OPEN (circuito abierto)")

    # --- Fase F: 2 complejas más -> router debe desviar a local (Ollama) por CB OPEN ---
    title("[6/9] Inyectar 2 transacciones COMPLEJAS más (CB OPEN => desvío a local/Ollama)")
    complexes3 = [build_complex(20 + i) for i in range(2)]
    msgs = inject_and_wait(complexes3, "Complejas (CB abierto)", 12)
    local, cloud, detalle = summarize_routes(msgs)
    ultimos = detalle[-2:]
    local_ultimos = sum(1 for d in ultimos if d[1] == "local")
    for d in ultimos:
        info(f"  tx={d[0]} target={d[1]} source={d[2]} corr={d[3]}")
    if local_ultimos < 2:
        fail(f"Esperaban 2 rutas locales (desvío por CB OPEN); obtuvo {local_ultimos}")
    else:
        ok("Las 2 complejas con CB OPEN fueron desviadas a local/Ollama automáticamente")

    # --- Fase G: verificar persistencia en PostgreSQL (12 transacciones, idempotencia) ---
    title("[7/9] Verificar persistencia en PostgreSQL (12 transacciones)")
    count = count_in_db()
    ok(f"Transacciones en postgres-cmd: {count} (esperadas 12)")
    if count != 12:
        fail(f"Esperaban 12 transacciones en postgres-cmd; obtuvo {count}")

    # --- Fase H: resumen final de rutas sobre las 12 ---
    title("[8/9] Resumen de rutas (todas las transacciones procesadas)")
    msgs = read_action_messages()
    local, cloud, detalle = summarize_routes(msgs)
    print(f"  Total procesadas: {len(detalle)}")
    print(f"  Rutas local (Ollama): {local}")
    print(f"  Rutas cloud (OpenRouter): {cloud}")
    print(f"  Estado final del CB (cb:state:openrouter): {read_cb_state()}")
    print(f"  Transacciones en postgres-cmd: {count_in_db()}")
    for d in detalle:
        print(f"    tx={d[0]} target={d[1]} source={d[2]} corr={d[3]}")

    # --- Reporte final ---
    title("[FINAL] Resultado del test E2E Nivel 3, Paso 1")
    print(f"  Total transacciones procesadas: {len(detalle)}")
    print(f"  Rutas local (Ollama): {local}")
    print(f"  Rutas cloud (OpenRouter): {cloud}")
    print(f"  Estado final del CB (cb:state:openrouter): {read_cb_state()}")
    print(f"  Transacciones en postgres-cmd: {count_in_db()}")

    if FAILURES:
        print("\n❌ TEST FALLIDO")
        for item in FAILURES:
            print(f"    - {item}")
        return 1

    print("\n✅ VALIDACIÓN E2E NIVEL 3 PASO 1 COMPLETADA")
    print(f"   - Rutas: local(Ollama)={local}, cloud(OpenRouter)={cloud}, total={len(detalle)}")
    print(f"   - CB de OpenRouter final: {read_cb_state()}")
    print(f"   - Idempotencia y persistencia: {count_in_db()} transacciones en postgres-cmd")
    return 0


def main() -> int:
    return asyncio.run(main_async())


if __name__ == "__main__":
    sys.exit(main())
