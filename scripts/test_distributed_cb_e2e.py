#!/usr/bin/env python
"""Test E2E del Circuit Breaker Distribuido (Nivel 2, Paso 3).

Valida que el estado del Circuit Breaker lives en Redis (compartido atómicamente)
y que se previene el "Thundering Herd" al recuperar el servicio.

Ejecucion dentro de la red de docker-compose:

    docker compose run --rm validation

Fases:
  1. Limpieza: truncar DBs, destruir streams, borrar claves cb:* y logisense:health:*.
  2. Fase 1 (Carga): mock de OpenRouter en fallo (500), 5 fallos consecutivos ->
     verificar que cb:state == "OPEN".
  3. Fase 2 (Thundering Herd): circuito OPEN, 3 workers concurrentes ->
     ninguno debe llamar al mock (todos fallback en < 1s), mock recibe 0 llamadas.
  4. Fase 3 (Recuperación controlada): esperar TTL, mock en SUCCESS, 3 workers
     concurrentes -> exactamente 1 llama al mock (ganador del SET NX), los otros 2
     usan fallback. Estado final: CLOSED, cb:failures == 0.

No requiere OPENROUTER_API_KEY real: se simula con funciones async locales que
incremente un contador de llamadas (el "mock").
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

# ---------------------------------------------------------------------------
# Configuracion
# ---------------------------------------------------------------------------
CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@postgres-cmd:5432/logisense_cmd"
)
QRY_DB_URL = os.getenv(
    "QRY_DB_URL", "postgresql://logisense:secret@postgres-qry:5432/logisense_qry"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
STREAM = os.getenv("TRANSACTIONS_STREAM", "transactions:raw")

CB_STATE_KEY = "cb:state"
CB_FAILURES_KEY = "cb:failures"
CB_HEALTH_KEY = "logisense:health:circuit_breaker"

# Para el test usamos un tiempo de recuperacion corto para no esperar 15s reales.
TEST_RECOVERY_TIMEOUT = 3.0
CB_FAILURE_THRESHOLD = 5

FAILURES: list[str] = []

# Contador de llamadas al "mock" de OpenRouter (compartido entre workers simulados).
mock_call_count = {"count": 0}


# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------
def title(text: str) -> None:
    print(f"\n{'='*68}\n{text}\n{'='*68}")


def ok(msg: str) -> None:
    print(f"  ✅ {msg}")


def fail(msg: str) -> None:
    print(f"  ❌ {msg}")
    FAILURES.append(msg)


def info(msg: str) -> None:
    print(f"  ·  {msg}")


def run_sql(url: str, statements: list[str], label: str) -> None:
    conn = psycopg2.connect(url, connect_timeout=10)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            for stmt in statements:
                cur.execute(stmt)
                info(f"OK → {stmt}")
    finally:
        conn.close()


def cleanup_redis(r: redis.Redis) -> None:
    """Borra claves de circuit breaker y stream de pruebas."""
    keys = r.keys("cb:*") + [CB_HEALTH_KEY] + [STREAM]
    if keys:
        deleted = r.delete(*keys)
        info(f"Claves eliminadas de Redis: {deleted} ({keys})")
    else:
        info("No habia claves cb:* ni stream para limpiar")


def cleanup() -> None:
    title("[1/5] Limpieza inicial")
    run_sql(
        QRY_DB_URL,
        ["TRUNCATE TABLE store_daily_stats, sync_watermark, transactions RESTART IDENTITY CASCADE;"],
        "postgres-qry",
    )
    run_sql(
        CMD_DB_URL,
        ["TRUNCATE TABLE transactions RESTART IDENTITY CASCADE;"],
        "postgres-cmd",
    )
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        cleanup_redis(r)
    finally:
        r.close()


def read_cb_state() -> str | None:
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
    try:
        return r.get(CB_STATE_KEY)
    finally:
        r.close()


def read_cb_failures() -> int:
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
    try:
        raw = r.get(CB_FAILURES_KEY)
        return int(raw) if raw else 0
    finally:
        r.close()


def read_cb_health() -> dict | None:
    """Simula la lectura que hace Streamlit desde Redis."""
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
    try:
        raw = r.get(CB_HEALTH_KEY)
        if raw is None:
            return None
        return json.loads(raw)
    finally:
        r.close()


# ---------------------------------------------------------------------------
# Funciones simuladas de llamada a OpenRouter (el "mock")
# ---------------------------------------------------------------------------
async def mock_openrouter_fail() -> str:
    """Simula una respuesta 500 de OpenRouter (falla siempre)."""
    mock_call_count["count"] += 1
    await asyncio.sleep(0.05)  # simula latencia de red minima
    raise Exception("HTTP 500 Internal Server Error")


async def mock_openrouter_success() -> str:
    """Simula una respuesta exitosa de OpenRouter."""
    mock_call_count["count"] += 1
    await asyncio.sleep(0.05)  # simula latencia de red minima
    return "Insight generado por el servidor mock de prueba."


# ---------------------------------------------------------------------------
# Crear instancia de CircuitBreaker compartiendo Redis
# ---------------------------------------------------------------------------
# El modulo circuit_breaker vive en services/workers/ dentro del contenedor.
sys.path.insert(0, "/app/services/workers")
from circuit_breaker import CircuitBreaker, CircuitBreakerError  # noqa: E402


def make_cb(worker_id: str) -> CircuitBreaker:
    r = redis.asyncio.Redis.from_url(REDIS_URL, decode_responses=True)
    return CircuitBreaker(
        failure_threshold=CB_FAILURE_THRESHOLD,
        recovery_timeout=TEST_RECOVERY_TIMEOUT,
        timeout_seconds=3.0,
        worker_id=worker_id,
        redis=r,
    )


# ---------------------------------------------------------------------------
# Fases del test
# ---------------------------------------------------------------------------
async def phase1_induce_failure() -> None:
    title("[2/5] Fase 1: Inducir fallo y abrir circuito distribuido (5 fallos)")
    mock_call_count["count"] = 0

    cb = make_cb("worker-test-1")

    for i in range(CB_FAILURE_THRESHOLD):
        try:
            await cb.call(mock_openrouter_fail)
        except CircuitBreakerError:
            # El CB ya esta OPEN, no hay mas llamadas. Esperado a partir del 5o fallo.
            pass
        except Exception:
            # Fallo de red/HTTP: el CB ya conto el fallo internamente.
            pass

    # Verificar estado en Redis
    state = read_cb_state()
    failures = read_cb_failures()
    ok(f"cb:state = {state}")
    ok(f"cb:failures = {failures}")
    ok(f"Llamadas al mock durante la fase = {mock_call_count['count']}")

    if state != "OPEN":
        fail(f"Esperaba cb:state=OPEN, obtuvo {state}")
    if failures != CB_FAILURE_THRESHOLD:
        fail(f"Esperaba cb:failures={CB_FAILURE_THRESHOLD}, obtuvo {failures}")


async def phase2_thundering_herd() -> None:
    title("[3/5] Fase 2: Aislamiento del Thundering Herd (circuito OPEN)")
    # El circuito ya esta OPEN de la fase 1. Verificarlo.
    state = read_cb_state()
    if state != "OPEN":
        fail(f"El circuito deberia estar OPEN para la fase 2, estado={state}")
        return

    mock_call_count["count"] = 0
    start = time.monotonic()

    # Crear 3 instancias de CircuitBreaker (simulando 3 workers) compartiendo Redis.
    cbs = [make_cb(f"worker-herd-{i}") for i in range(3)]

    # Lanzar 3 llamadas concurrentes. Todas deben fallar rapido (fast-fail).
    results = await asyncio.gather(
        *[cb.call(mock_openrouter_fail) for cb in cbs],
        return_exceptions=True,
    )

    elapsed = time.monotonic() - start

    circuit_breaker_errors = sum(
        1 for r in results if isinstance(r, CircuitBreakerError)
    )
    other_errors = sum(
        1 for r in results if isinstance(r, Exception) and not isinstance(r, CircuitBreakerError)
    )
    successes = sum(1 for r in results if not isinstance(r, Exception))

    ok(f"Tiempo total: {elapsed:.2f}s (< 1s esperado)")
    ok(f"CircuitBreakerError (fast-fail): {circuit_breaker_errors}/3")
    ok(f"Llamadas al mock durante la fase = {mock_call_count['count']} (debe ser 0)")

    if elapsed >= 1.0:
        fail(f"El fast-fail tardo {elapsed:.2f}s (>= 1s), no es inmediato")
    if circuit_breaker_errors != 3:
        fail(f"Esperaban 3 CircuitBreakerError, obtuvieron {circuit_breaker_errors}")
    if mock_call_count["count"] != 0:
        fail(f"El mock recibio {mock_call_count['count']} llamadas, esperaba 0")
    if successes != 0:
        fail(f"No debieron haber exitos, obtuvieron {successes}")


async def phase3_recovery() -> None:
    title("[4/5] Fase 3: Recuperación controlada (mock a SUCCESS, 3 workers concurrentes)")
    # Esperar a que expire el TTL de OPEN (cb:state se borra de Redis).
    info(f"Esperando {TEST_RECOVERY_TIMEOUT + 1}s para que expire el TTL de OPEN...")
    await asyncio.sleep(TEST_RECOVERY_TIMEOUT + 1)

    state_before = read_cb_state()
    info(f"cb:state tras expiracion del TTL: {state_before} (debe ser None)")
    if state_before is not None:
        fail(f"Esperaba cb:state=None tras TTL, obtuvo {state_before}")

    # Restaurar mock a SUCCESS y resetear contador.
    mock_call_count["count"] = 0

    # Lanzar 3 llamadas concurrentes. Solo el ganador del SET NX debe llamar al mock.
    cbs = [make_cb(f"worker-recovery-{i}") for i in range(3)]
    results = await asyncio.gather(
        *[cb.call(mock_openrouter_success) for cb in cbs],
        return_exceptions=True,
    )

    successes = [r for r in results if not isinstance(r, Exception)]
    cb_errors = [r for r in results if isinstance(r, CircuitBreakerError)]
    other_errors = [
        r for r in results if isinstance(r, Exception) and not isinstance(r, CircuitBreakerError)
    ]

    ok(f"Llamadas al mock durante la recuperacion = {mock_call_count['count']} (debe ser 1)")
    ok(f"Exitos (llamada real al mock): {len(successes)}")
    ok(f"CircuitBreakerError (HALF_OPEN ocupado): {len(cb_errors)}")
    if other_errors:
        ok(f"Otros errores: {len(other_errors)}")

    # Verificacion clave: exactamente 1 llamada real al mock.
    if mock_call_count["count"] != 1:
        fail(f"Se esperaba exactamente 1 llamada al mock, se hicieron {mock_call_count['count']}")

    # Estado final: CLOSED, fallos = 0.
    state_after = read_cb_state()
    failures_after = read_cb_failures()
    ok(f"cb:state final = {state_after} (debe ser CLOSED)")
    ok(f"cb:failures final = {failures_after} (debe ser 0)")

    if state_after != "CLOSED":
        fail(f"Esperaba cb:state=CLOSED, obtuvo {state_after}")
    if failures_after != 0:
        fail(f"Esperaba cb:failures=0, obtuvo {failures_after}")

    # Verificar que la clave de salud esta publicada para el dashboard.
    health = read_cb_health()
    if health is None:
        fail("No hay clave logisense:health:circuit_breaker publicada para el dashboard")
    else:
        ok(f"Clave de salud publicada: state={health.get('state')}, failures={health.get('consecutive_failures')}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
async def main_async() -> int:
    print("=" * 68)
    print("  TEST E2E · Circuit Breaker Distribuido (Redis) · LogiSense")
    print("=" * 68)
    print(f"CMD_DB_URL = {CMD_DB_URL}")
    print(f"REDIS_URL  = {REDIS_URL}")
    print(f"Stream     = {STREAM}")
    print(f"Umbral     = {CB_FAILURE_THRESHOLD} fallos")
    print(f"Recuperacion test = {TEST_RECOVERY_TIMEOUT}s")

    cleanup()

    await phase1_induce_failure()
    await phase2_thundering_herd()
    await phase3_recovery()

    return report()


def report() -> int:
    title("[FINAL] Resultado del test de Circuit Breaker Distribuido")
    if FAILURES:
        print("\n❌ TEST FALLIDO")
        for item in FAILURES:
            print(f"    - {item}")
        return 1
    print("\n✅ TEST EXITOSO: Circuit Breaker Distribuido verificado")
    print("   - cb:state paso a OPEN tras 5 fallos consecutivos")
    print("   - Thundering Herd evitado: 0 llamadas al mock con circuito OPEN")
    print("   - Recuperacion: exactamente 1 llamada al mock (ganador SET NX)")
    print("   - Estado final: CLOSED, cb:failures = 0")
    print("   - Clave logisense:health:circuit_breaker publicada para Streamlit")
    return 0


def main() -> int:
    return asyncio.run(main_async())


if __name__ == "__main__":
    sys.exit(main())
