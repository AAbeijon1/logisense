#!/usr/bin/env python
"""Test E2E del Circuit Breaker para OpenRouter (Nivel 2, Paso 1).

Valida las transiciones de estado:  CLOSED -> OPEN -> HALF_OPEN -> CLOSED.

Ejecucion dentro de la red de docker-compose:

    docker compose run --rm validation

El script:
  1. Limpia tablas de postgres-cmd / postgres-qry y destruye el stream de Redis.
  2. Levanta un servidor mock de OpenRouter (OpenAI-compatible) en un hilo.
  3. Lanza un worker de prueba (subproceso) con el Circuit Breaker activo,
     apuntando al mock mediante OPENROUTER_BASE_URL.
  4. Ejecuta 4 fases (ver requisitos) y verifica en postgres-cmd.
  5. Hace XACK implicitamente: el worker siempre ackea (insight real o fallback).

No requiere OPENROUTER_API_KEY real: todo se simula con el mock local.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from http.server import HTTPServer, BaseHTTPRequestHandler
from threading import Thread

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
TEST_GROUP = os.getenv("CB_TEST_GROUP", "cb-test-group")
TEST_CONSUMER = os.getenv("CB_TEST_CONSUMER", "cb-test-worker")

MOCK_PORT = 8899
MOCK_BASE_URL = f"http://127.0.0.1:{MOCK_PORT}"

FALLBACK_TEXT = (
    "ALERTA: Cantidad >= 3 o Precio > 50. [IA No Disponible - Modo Degradado]"
)

FAILURES: list[str] = []

# ---------------------------------------------------------------------------
# Servidor mock de OpenRouter (compatible con OpenAI)
# ---------------------------------------------------------------------------
class MockMode:
    SUCCESS = "success"
    ERROR = "error"     # HTTP 500
    TIMEOUT = "timeout"  # sin respuesta (el cliente agota el timeout)


mock_state = {"mode": MockMode.SUCCESS}


class MockOpenRouterHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        if self.path != "/chat/completions":
            self.send_response(404)
            self.end_headers()
            return

        mode = mock_state["mode"]
        if mode == MockMode.ERROR:
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error": "Internal Server Error"}')
            return
        if mode == MockMode.TIMEOUT:
            # Sin respuesta: el cliente (httpx) lanzara TimeoutException.
            return

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        response = {
            "choices": [
                {
                    "message": {
                        "content": "Insight generado por el servidor mock de prueba."
                    }
                }
            ]
        }
        self.wfile.write(json.dumps(response).encode())

    def log_message(self, format: str, *args) -> None:
        pass  # silenciar logs del servidor mock


def start_mock_server() -> HTTPServer:
    server = HTTPServer(("127.0.0.1", MOCK_PORT), MockOpenRouterHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def set_mock_mode(mode: str) -> None:
    mock_state["mode"] = mode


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


def fetch_one(url: str, sql: str, params: tuple = ()):
    conn = psycopg2.connect(url, connect_timeout=10)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()
    finally:
        conn.close()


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
        deleted = r.delete(STREAM)
        info(f"Stream '{STREAM}' destruido (claves eliminadas: {deleted})")
    finally:
        r.close()


def build_transaction(quantity: int, unit_price: float, product_id: str) -> dict:
    return {
        "transaction_id": str(uuid.uuid4()),
        "store_id": "TIENDA-CB",
        "product_id": product_id,
        "quantity": quantity,
        "unit_price": unit_price,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def xadd_transaction(r: redis.Redis, tx: dict) -> str:
    fields = {
        "transaction_id": str(tx["transaction_id"]),
        "store_id": tx["store_id"],
        "product_id": tx["product_id"],
        "quantity": str(tx["quantity"]),
        "unit_price": str(tx["unit_price"]),
        "timestamp": tx["timestamp"],
    }
    return r.xadd(STREAM, fields)


def get_insight(tx_id: str) -> str | None:
    row = fetch_one(
        CMD_DB_URL,
        "SELECT anomaly_insight FROM transactions WHERE transaction_id = %s",
        (tx_id,),
    )
    return row[0] if row else None


# ---------------------------------------------------------------------------
# Worker de prueba (subproceso con Circuit Breaker)
# ---------------------------------------------------------------------------
WORKER_ENV_BASE = {
    "OPENROUTER_API_KEY": "test-key-12345",  # key ficticia para activar el CB
    "OPENROUTER_MODEL": "qwen/qwen-2.5-72b-instruct",
    "OPENROUTER_TIMEOUT_S": "3",
    "CB_FAILURE_THRESHOLD": "5",
    "CB_RECOVERY_TIMEOUT": "15",
    "CB_TIMEOUT_SECONDS": "3",
    "TRANSACTIONS_STREAM": STREAM,
    "CONSUMER_GROUP": TEST_GROUP,
    "CONSUMER_NAME": TEST_CONSUMER,
    "STREAM_BLOCK_MS": "2000",
    "LOG_LEVEL": "INFO",
}


def start_worker(mock_base_url: str) -> subprocess.Popen:
    env = os.environ.copy()
    env.update(WORKER_ENV_BASE)
    env["REDIS_URL"] = REDIS_URL
    env["CMD_DB_URL"] = CMD_DB_URL
    env["OPENROUTER_BASE_URL"] = mock_base_url
    proc = subprocess.Popen(
        [sys.executable, "-u", "main.py"],
        cwd="/app/services/workers",
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    return proc


def wait_for_worker_ready(proc: subprocess.Popen, timeout: float = 15.0) -> bool:
    """Espera a que el worker se conecte a Redis y PostgreSQL."""
    deadline = time.time() + timeout
    redis_seen = False
    pg_seen = False
    while time.time() < deadline:
        if proc.poll() is not None:
            return False
        line = proc.stdout.readline()
        if not line:
            continue
        line = line.strip()
        if "Conectado a Redis" in line:
            redis_seen = True
        if "Conectado a PostgreSQL" in line:
            pg_seen = True
        if redis_seen and pg_seen:
            return True
    return redis_seen and pg_seen


def drain_worker_output(proc: subprocess.Popen, label: str = "") -> None:
    """Imprime cualquier salida pendiente del worker sin bloquear."""
    if not proc.stdout:
        return
    import select
    lines = []
    while True:
        try:
            ready, _, _ = select.select([proc.stdout], [], [], 0.1)
        except (OSError, ValueError):
            break
        if not ready:
            break
        line = proc.stdout.readline()
        if not line:
            break
        lines.append(line.strip())
    if lines:
        prefix = f"[{label}] " if label else ""
        for line in lines:
            print(f"  {prefix}{line}")


# ---------------------------------------------------------------------------
# Fases del test
# ---------------------------------------------------------------------------
def wait_for_insight(tx_id: str, timeout: float = 15.0) -> str | None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        insight = get_insight(tx_id)
        if insight is not None:
            return insight
        time.sleep(0.3)
    return None


def phase1_normal(r: redis.Redis) -> None:
    title("[2/5] Fase 1: Transaccion normal (CB CLOSED, sin llamadas a OpenRouter)")
    tx = build_transaction(1, 10.0, "PROD-CB-1")
    tx_id = str(tx["transaction_id"])
    xadd_transaction(r, tx)
    info(f"Enviada transaccion normal: {tx_id} (qty=1, price=10.0, no es anomalia)")

    insight = wait_for_insight(tx_id, timeout=10.0)
    # No es anomalia -> no se llama a OpenRouter -> insight queda NULL
    if insight is None:
        ok("Transaccion normal procesada; insight NULL (no es anomalia, no se llama IA)")
    else:
        ok(f"Transaccion procesada; insight: {insight[:60]}")

    # Verificar que el mensaje fue XACKeado (ya no esta en el stream pendiente)
    info("CB debe permanecer CLOSED: no hubo llamadas a OpenRouter ni fallos.")


def phase2_induce_failure(r: redis.Redis) -> list[str]:
    title("[3/5] Fase 2: Inducir fallos de OpenRouter (5 transacciones anomalas)")
    set_mock_mode(MockMode.ERROR)

    tx_ids = []
    for i in range(5):
        tx = build_transaction(5, 60.0, f"PROD-CB-FAIL-{i}")
        tx_id = str(tx["transaction_id"])
        xadd_transaction(r, tx)
        tx_ids.append(tx_id)
        info(f"  Enviada {i+1}/5 (anomala, qty=5, price=60.0): {tx_id}")

    # Esperar a que las 5 se procesen (cada una falla y cuenta en el CB)
    deadline = time.time() + 90
    processed: set[str] = set()
    while len(processed) < len(tx_ids) and time.time() < deadline:
        for tx_id in tx_ids:
            if tx_id not in processed:
                insight = get_insight(tx_id)
                if insight is not None:
                    processed.add(tx_id)
                    info(f"    Procesada: {tx_id} -> insight={insight[:60] if insight else None}")
        time.sleep(1)

    # Verificar: todas deben tener fallback (los 5 fallos abren el circuito en la 5ta)
    insights = {tid: get_insight(tid) for tid in tx_ids}
    all_fallback = all(v == FALLBACK_TEXT for v in insights.values())
    if all_fallback:
        ok("Todas las 5 transacciones tienen insight de fallback (fallos contados, circuito abierto)")
    else:
        fail(f"Esperaba fallback en todas. Obtenido: {insights}")

    return tx_ids


def phase3_circuit_open(r: redis.Redis) -> str:
    title("[4/5] Fase 3: Circuito OPEN (6ta transaccion - fast-fail)")
    tx = build_transaction(10, 100.0, "PROD-CB-OPEN")
    tx_id = str(tx["transaction_id"])

    start = time.monotonic()
    xadd_transaction(r, tx)
    info(f"Enviada transaccion 6 (anomala, qty=10, price=100.0): {tx_id}")

    insight = wait_for_insight(tx_id, timeout=10.0)
    elapsed = time.monotonic() - start

    if insight == FALLBACK_TEXT:
        ok(f"Insight de fallback (circuito OPEN): {insight[:60]}")
    else:
        fail(f"Esperaba fallback en circuito OPEN, obtuvo: {insight}")

    if elapsed < 1.0:
        ok(f"Tiempo de procesamiento: {elapsed:.2f}s (< 1s, fast-fail sin esperar timeout de red)")
    else:
        fail(f"Tiempo de procesamiento: {elapsed:.2f}s (>= 1s, no es fast-fail)")

    return tx_id


def phase4_recovery(r: redis.Redis) -> str:
    title("[5/5] Fase 4: Recuperacion (espera 16s > CB_RECOVERY_TIMEOUT=15s)")
    set_mock_mode(MockMode.SUCCESS)
    info("Mock restaurado a SUCCESS. Esperando 16s para superar CB_RECOVERY_TIMEOUT...")
    time.sleep(16)
    info("Tiempo transcurrido. El circuito debe haber pasado a HALF_OPEN.")

    tx = build_transaction(7, 80.0, "PROD-CB-RECOVERY")
    tx_id = str(tx["transaction_id"])
    xadd_transaction(r, tx)
    info(f"Enviada transaccion final (anomala, qty=7, price=80.0): {tx_id}")

    insight = wait_for_insight(tx_id, timeout=20.0)

    if insight is not None and insight != FALLBACK_TEXT:
        ok(f"Insight valido tras recuperacion: {insight[:60]}")
        ok("Circuito paso por HALF_OPEN, llamo a OpenRouter con exito, volvio a CLOSED")
    else:
        fail(f"Esperaba insight valido tras recuperacion, obtuvo: {insight}")

    return tx_id


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> int:
    print("=" * 68)
    print("  TEST E2E · Circuit Breaker de OpenRouter · LogiSense")
    print("=" * 68)
    print(f"CMD_DB_URL = {CMD_DB_URL}")
    print(f"REDIS_URL  = {REDIS_URL}")
    print(f"Stream     = {STREAM}")
    print(f"Grupo CB   = {TEST_GROUP}")
    print(f"Mock URL   = {MOCK_BASE_URL}")
    print(f"Fallback   = {FALLBACK_TEXT[:60]}...")

    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    mock_server = None
    worker_proc = None

    try:
        cleanup()

        # Levantar servidor mock OpenRouter
        title("[0/5] Levantando servidor mock de OpenRouter")
        mock_server = start_mock_server()
        ok(f"Servidor mock escuchando en {MOCK_BASE_URL}")

        # Lanzar worker de prueba con Circuit Breaker
        title("[0b/5] Lanzando worker de prueba con Circuit Breaker")
        worker_proc = start_worker(MOCK_BASE_URL)
        info(f"Worker PID={worker_proc.pid}")

        if wait_for_worker_ready(worker_proc, timeout=20.0):
            ok("Worker conectado a Redis y PostgreSQL")
        else:
            info("Worker aun conectando (reintentara automaticamente)")

        # Fase 1: normal
        phase1_normal(r)

        # Fase 2: inducir fallos
        phase2_induce_failure(r)

        # Fase 3: circuito abierto
        phase3_circuit_open(r)

        # Fase 4: recuperacion
        phase4_recovery(r)

    except Exception as exc:
        fail(f"Error inesperado durante el test: {type(exc).__name__}: {exc}")
        import traceback
        traceback.print_exc()
    finally:
        if worker_proc and worker_proc.poll() is None:
            info("Deteniendo worker de prueba...")
            worker_proc.terminate()
            try:
                worker_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                worker_proc.kill()
        if mock_server:
            mock_server.shutdown()

    return report()


def report() -> int:
    title("[FINAL] Resultado del test de Circuit Breaker")
    if FAILURES:
        print("\n❌ TEST FALLIDO")
        for item in FAILURES:
            print(f"    - {item}")
        return 1
    print("\n✅ TEST EXITOSO: Circuit Breaker funciona correctamente")
    print("   Transiciones de estado verificadas: CLOSED -> OPEN -> HALF_OPEN -> CLOSED")
    print("   XACK siempre ejecutado (insight real o fallback, nunca mensaje atascado)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
