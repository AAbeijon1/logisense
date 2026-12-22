#!/usr/bin/env python
"""Test E2E de Observabilidad del Circuit Breaker (Nivel 2, Paso 2).

Valida que el worker publique su estado en Redis (clave
logisense:health:circuit_breaker) y que un lector (simulando Streamlit)
pueda consumirlo en tiempo real.

Ejecucion dentro de la red de docker-compose:

    docker compose run --rm validation

Fases:
  1. Limpieza: truncar DBs, destruir stream, borrar clave de salud en Redis.
  2. Estado inicial: verificar que no hay clave publicada (o que no es OPEN).
  3. Inducir fallo: 5 transacciones con mock 500 -> circuito OPEN publicado.
  4. Lectura: afirmar que se deriva "OPEN" / "MODO DEGRADADO".
  5. Recuperacion: mock a SUCCESS, espera 16s, 1 transaccion -> CLOSED publicado.

No requiere OPENROUTER_API_KEY real: todo se simula con un mock local.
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
TEST_GROUP = os.getenv("CB_TEST_GROUP", "cb-obs-group")
TEST_CONSUMER = os.getenv("CB_TEST_CONSUMER", "cb-obs-worker")

MOCK_PORT = 8899
MOCK_BASE_URL = f"http://127.0.0.1:{MOCK_PORT}"
CB_HEALTH_KEY = "logisense:health:circuit_breaker"

FAILURES: list[str] = []

# ---------------------------------------------------------------------------
# Servidor mock de OpenRouter (compatible con OpenAI)
# ---------------------------------------------------------------------------
class MockMode:
    SUCCESS = "success"
    ERROR = "error"     # HTTP 500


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

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        response = {"choices": [{"message": {"content": "Insight del servidor mock"}}]}
        self.wfile.write(json.dumps(response).encode())

    def log_message(self, format: str, *args) -> None:
        pass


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
    title("[1/6] Limpieza inicial")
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
        r.delete(STREAM)
        r.delete(CB_HEALTH_KEY)
        info(f"Stream '{STREAM}' y clave '{CB_HEALTH_KEY}' eliminados de Redis")
    finally:
        r.close()


def build_transaction(quantity: int, unit_price: float, product_id: str) -> dict:
    return {
        "transaction_id": str(uuid.uuid4()),
        "store_id": "TIENDA-OBS",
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


def read_cb_health() -> dict | None:
    """Simula la lectura que hace Streamlit: lee la clave de Redis."""
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
    try:
        raw = r.get(CB_HEALTH_KEY)
        if raw is None:
            return None
        return json.loads(raw)
    finally:
        r.close()


def wait_for_health_state(expected_state: str, timeout: float = 30.0) -> dict | None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        health = read_cb_health()
        if health is not None and health.get("state") == expected_state:
            return health
        time.sleep(0.5)
    return None


# ---------------------------------------------------------------------------
# Worker de prueba (subproceso con Circuit Breaker + publicacion en Redis)
# ---------------------------------------------------------------------------
WORKER_ENV_BASE = {
    "OPENROUTER_API_KEY": "test-key-obs-12345",
    "OPENROUTER_MODEL": "qwen/qwen-2.5-72b-instruct",
    "OPENROUTER_TIMEOUT_S": "3",
    "CB_FAILURE_THRESHOLD": "5",
    "CB_RECOVERY_TIMEOUT": "15",
    "CB_TIMEOUT_SECONDS": "3",
    "TRANSACTIONS_STREAM": STREAM,
    "CONSUMER_GROUP": TEST_GROUP,
    "CONSUMER_NAME": TEST_CONSUMER,
    "STREAM_BLOCK_MS": "2000",
    "WORKER_ID": "obs-worker-1",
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


def wait_for_worker_ready(proc: subprocess.Popen, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    redis_seen = pg_seen = False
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


# ---------------------------------------------------------------------------
# Fases del test
# ---------------------------------------------------------------------------
def phase1_initial(r: redis.Redis) -> None:
    title("[2/6] Fase 1: Estado inicial (sin clave publicada todavía)")
    health = read_cb_health()
    if health is None:
        ok("No hay clave de salud publicada (esperado al iniciar)")
    else:
        info(f"Clave ya existe: {health} (el worker puede haberla publicado)")


def phase2_induce_failure(r: redis.Redis) -> None:
    title("[3/6] Fase 2: Inducir fallo y abrir circuito (5 transacciones, mock 500)")
    set_mock_mode(MockMode.ERROR)

    for i in range(5):
        tx = build_transaction(5, 60.0, f"PROD-OBS-FAIL-{i}")
        xadd_transaction(r, tx)
        info(f"  Enviada {i+1}/5 (anomala): {str(tx['transaction_id'])[:8]}...")

    # Esperar a que el circuito se abra (state=OPEN)
    health = wait_for_health_state("OPEN", timeout=60.0)
    if health is None:
        fail("El circuito nunca paso a OPEN en Redis")
        return

    state = health.get("state")
    failures = health.get("consecutive_failures")
    last_transition = health.get("last_transition_at")
    worker_id = health.get("worker_id")

    ok(f"Clave '{CB_HEALTH_KEY}' publicada en Redis")
    ok(f"state = {state}")
    ok(f"consecutive_failures = {failures}")
    ok(f"last_transition_at = {last_transition}")
    ok(f"worker_id = {worker_id}")

    if state != "OPEN":
        fail(f"Esperaba state=OPEN, obtuvo {state}")
    if failures != 5:
        fail(f"Esperaba consecutive_failures=5, obtuvo {failures}")
    if last_transition is None:
        fail("last_transition_at no debe ser None")


def phase3_read( ) -> None:
    title("[4/6] Fase 3: Verificacion de lectura (derivar estado OPEN)")
    health = read_cb_health()
    if health is None:
        fail("No se pudo leer la clave de salud de Redis")
        return

    state = health.get("state")
    if state == "OPEN":
        ok("Lectura OK: se deriva 'OPEN' -> MODO DEGRADADO ACTIVO")
    else:
        fail(f"Esperaba state=OPEN para derivar MODO DEGRADADO, obtuvo {state}")


def phase4_recovery(r: redis.Redis) -> None:
    title("[5/6] Fase 4: Recuperacion (mock a SUCCESS, espera 16s > 15s)")
    set_mock_mode(MockMode.SUCCESS)
    info("Mock restaurado a SUCCESS. Esperando 16s para superar CB_RECOVERY_TIMEOUT=15s...")
    time.sleep(16)

    tx = build_transaction(7, 80.0, "PROD-OBS-RECOVERY")
    xadd_transaction(r, tx)
    info(f"Enviada transaccion final (anomala): {str(tx['transaction_id'])[:8]}...")

    health = wait_for_health_state("CLOSED", timeout=30.0)
    if health is None:
        fail("El circuito nunca volvió a CLOSED tras la recuperación")
        return

    state = health.get("state")
    failures = health.get("consecutive_failures")
    ok(f"Clave publicada tras recuperacion: state={state}, failures={failures}")

    if state != "CLOSED":
        fail(f"Esperaba state=CLOSED, obtuvo {state}")
    if failures != 0:
        fail(f"Esperaba consecutive_failures=0, obtuvo {failures}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> int:
    print("=" * 68)
    print("  TEST E2E · Observabilidad del Circuit Breaker · LogiSense")
    print("=" * 68)
    print(f"CMD_DB_URL = {CMD_DB_URL}")
    print(f"REDIS_URL  = {REDIS_URL}")
    print(f"Stream     = {STREAM}")
    print(f"Clave CB   = {CB_HEALTH_KEY}")
    print(f"Mock URL   = {MOCK_BASE_URL}")

    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    mock_server = None
    worker_proc = None

    try:
        cleanup()

        title("[0/6] Levantando servidor mock de OpenRouter")
        mock_server = start_mock_server()
        ok(f"Servidor mock escuchando en {MOCK_BASE_URL}")

        title("[0b/6] Lanzando worker de prueba (CB + publicacion en Redis)")
        worker_proc = start_worker(MOCK_BASE_URL)
        info(f"Worker PID={worker_proc.pid}")

        if wait_for_worker_ready(worker_proc, timeout=20.0):
            ok("Worker conectado a Redis y PostgreSQL")
        else:
            info("Worker aun conectando (reintentara automaticamente)")

        phase1_initial(r)
        phase2_induce_failure(r)
        phase3_read()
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
    title("[FINAL] Resultado del test de Observabilidad del CB")
    if FAILURES:
        print("\n❌ TEST FALLIDO")
        for item in FAILURES:
            print(f"    - {item}")
        return 1
    print("\n✅ TEST EXITOSO: Observabilidad del Circuit Breaker verificada")
    print("   El worker publica el estado en Redis en cada transición:")
    print("   CLOSED -> OPEN -> (espera) -> CLOSED")
    print("   Streamlit puede leer la clave y mostrar el badge visual.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
