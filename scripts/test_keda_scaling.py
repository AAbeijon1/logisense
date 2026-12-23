#!/usr/bin/env python3
"""Validación E2E de auto-scaling KEDA sobre Redis Streams (LogiSense).

Secuencia:
  1. Estado inicial: kubectl get pods -l app=agent-analyst (debe ser 1 pod).
  2. Burst de 50 transacciones vía API FastAPI (fire-and-forget).
  3. Monitoreo durante 60 s: kubectl get pods cada 5 s, imprime conteo de pods.
     Objetivo: demostrar que el número de pods sube (2, 3 o más).
  4. Espera a que la cola se vacíe (XPENDING == 0).
  5. Espera cooldown de KEDA y verifica que vuelve a minReplicaCount.
  6. Integridad: XPENDING transactions:main analyst_group == 0.

Requisitos: clúster K3s con KEDA instalado, manifiestos de k8s/ aplicados y
kubectl en el PATH.

Configuración vía variables de entorno (valores por defecto para el host local).
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

import redis
import requests

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
API_URL = "http://localhost:8000"
REDIS_URL = "redis://localhost:6379/0"
# streamName y consumerGroup tal como los pide la consigna de KEDA.
STREAM_NAME = "transactions:main"
CONSUMER_GROUP = "analyst_group"
NAMESPACE = "logisense"
APP_LABEL = "agent-analyst"

MONITOR_SECONDS = 60
POLL_INTERVAL = 5
BURST_COUNT = 50
# Cooldown de KEDA (5 min). Para tests rápidos se puede reducir con
# KEDA_COOLDOWN_SECONDS.
COOLDOWN_SECONDS = int(__import__("os").getenv("KEDA_COOLDOWN_SECONDS", "300"))


def log(msg: str) -> None:
    print(f"[test_keda_scaling] {msg}", flush=True)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# kubectl helpers
# ---------------------------------------------------------------------------
def kubectl(args: list[str]) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(
            ["kubectl"] + args,
            capture_output=True,
            text=True,
            timeout=20,
        )
    except FileNotFoundError:
        print(
            "  [kubectl] NO ENCONTRADO en PATH. "
            "Se necesita clúster K3s + kubectl instalados.",
            flush=True,
        )
        # Devuelve un objeto con returncode != 0 para que el llamador lo detecte.
        class _FakeResult:
            returncode = 127
            stdout = ""
            stderr = "kubectl not found"

        return _FakeResult()  # type: ignore[return-value]


def count_pods() -> int:
    out = kubectl(
        ["get", "pods", "-n", NAMESPACE, "-l", f"app={APP_LABEL}", "-o", "json"]
    )
    if out.returncode != 0:
        err = out.stderr.strip() or out.stdout.strip()
        log(f"  kubectl error: {err}")
        return -1
    try:
        data = json.loads(out.stdout)
        items = data.get("items", [])
        running = [
            i for i in items
            if i.get("status", {}).get("phase") == "Running"
        ]
        return len(running)
    except (json.JSONDecodeError, KeyError) as exc:
        log(f"  error parseando kubectl: {exc}")
        return -1


def print_pods() -> None:
    out = kubectl(
        ["get", "pods", "-n", NAMESPACE, "-l", f"app={APP_LABEL}",
         "-o", "wide"]
    )
    if out.returncode == 0:
        for line in out.stdout.splitlines():
            print(f"  {line}")
    else:
        print(f"  (no se pudieron listar pods: {out.stderr.strip()})")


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
# Redis / integridad
# ---------------------------------------------------------------------------
def xpending_count() -> int:
    try:
        rdb = redis.Redis.from_url(REDIS_URL, decode_responses=True)
        info = rdb.xpending(STREAM_NAME, CONSUMER_GROUP)
        rdb.close()
        # xpending devuelve dict con clave 'pending' o una lista según versión.
        if isinstance(info, dict):
            return int(info.get("pending", 0))
        return int(info[0]) if info else 0
    except Exception as exc:
        log(f"  error leyendo XPENDING: {exc}")
        return -1


# ---------------------------------------------------------------------------
# Secuencia de validación
# ---------------------------------------------------------------------------
def step_initial_state() -> bool:
    log("Paso 1: estado inicial de agent-analyst")
    n = count_pods()
    if n == -1:
        log("  No se pudo consultar kubectl (¿clúster K3s levantado?)")
        return False
    log(f"  pods agent-analyst Running: {n}")
    print_pods()
    if n != 1:
        log(f"  ADVERTENCIA: se esperaba 1 pod, hay {n}")
    return True


def step_burst_injection() -> None:
    log(f"Paso 2: inyección de burst de {BURST_COUNT} transacciones (fire-and-forget)")
    sent = 0
    for i in range(BURST_COUNT):
        tx = {
            "transaction_id": str(uuid.uuid4()),
            "store_id": f"STORE-BURST-{i % 5}",
            "product_id": f"PROD-BURST-{i}",
            "quantity": (i % 10) + 1,
            "unit_price": round(10.0 + (i % 5), 2),
            "timestamp": now_iso(),
        }
        if post_transaction(tx):
            sent += 1
        if (i + 1) % 10 == 0:
            log(f"  enviadas {i + 1}/{BURST_COUNT}")
    log(f"  burst completado: {sent}/{BURST_COUNT} aceptadas por la API")


def step_monitor_scaling() -> int:
    log(f"Paso 3: monitoreo de escalado durante {MONITOR_SECONDS}s "
        f"(cada {POLL_INTERVAL}s)")
    max_pods = 0
    deadline = time.time() + MONITOR_SECONDS
    while time.time() < deadline:
        n = count_pods()
        if n == -1:
            log("  no se pudo obtener conteo de pods")
            break
        if n > max_pods:
            max_pods = n
        log(f"  pods agent-analyst Running: {n} (máx: {max_pods})")
        print_pods()
        time.sleep(POLL_INTERVAL)
    log(f"  máximo de réplicas alcanzado: {max_pods}")
    return max_pods


def step_wait_queue_empty(timeout_s: int = 120) -> bool:
    log(f"Paso 4: esperando a que la cola se vacíe (máx {timeout_s}s)")
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        pend = xpending_count()
        if pend == -1:
            log("  no se pudo leer XPENDING")
            return False
        log(f"  XPENDING {STREAM_NAME}/{CONSUMER_GROUP} = {pend}")
        if pend == 0:
            log("  cola vacía")
            return True
        time.sleep(3)
    log("  TIEMPO AGOTADO esperando a que la cola se vacíe")
    return False


def step_scale_down() -> bool:
    log(f"Paso 5: esperando cooldown de KEDA ({COOLDOWN_SECONDS}s) "
        f"y verificando scale-down a minReplicaCount=1")
    # Nota: en un test real se esperaría el cooldown completo. Aquí se hace
    # un sondeo reducido si KEDA_COOLDOWN_SECONDS se acortó vía env.
    wait_s = min(COOLDOWN_SECONDS, 60)
    deadline = time.time() + wait_s
    last_n = None
    while time.time() < deadline:
        n = count_pods()
        if n == -1:
            break
        last_n = n
        log(f"  pods agent-analyst Running: {n}")
        if n <= 1:
            log("  scale-down confirmado: volvió a minReplicaCount=1")
            return True
        time.sleep(10)
    if last_n is not None and last_n > 1:
        log(f"  todavía hay {last_n} pods tras el cooldown reducido "
            f"(espera completa de {COOLDOWN_SECONDS}s en entorno real)")
    return last_n is not None and last_n <= 1


def step_integrity() -> bool:
    log("Paso 6: verificación de integridad (XPENDING debe ser 0)")
    pend = xpending_count()
    if pend == -1:
        return False
    log(f"  XPENDING {STREAM_NAME}/{CONSUMER_GROUP} = {pend}")
    if pend == 0:
        log("  INTEGRIDAD OK: sin mensajes pending/huérfanos (XACK funcionó)")
        return True
    log("  INTEGRIDAD FALLIDA: hay mensajes pending sin XACK")
    return False


def main() -> int:
    failures: list[str] = []

    log("=== Validación E2E de auto-scaling KEDA (LogiSense) ===")

    if not step_initial_state():
        failures.append("no se pudo leer el estado inicial de pods")

    step_burst_injection()

    max_pods = step_monitor_scaling()
    if max_pods <= 1:
        failures.append(
            f"no se evidenció auto-scaling (máx {max_pods} réplicas)"
        )

    if not step_wait_queue_empty():
        failures.append("la cola no se vació en el tiempo esperado")

    scaled_down = step_scale_down()
    if not scaled_down:
        failures.append("no se confirmó scale-down a minReplicaCount")

    if not step_integrity():
        failures.append("XPENDING distinto de 0 (mensajes sin XACK)")

    log("")
    log("=== Resultado final ===")
    if failures:
        log("RESULTADO: [FALLO] Validación de auto-scaling KEDA fallida")
        for f in failures:
            log(f"  - {f}")
        return 1
    log("RESULTADO: [OK] Auto-scaling KEDA verificado (scale-up + scale-down + XACK)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
