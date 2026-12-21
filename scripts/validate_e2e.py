#!/usr/bin/env python
"""LogiSense - Validación End-to-End del pipeline CQRS.

Corre DENTRO de la red de docker-compose (usa los nombres de servicio como hosts):

    docker compose run --rm validation

Pasos:
  1. Limpieza: TRUNCATE de las tablas de proyección (qry) y de transactions (cmd).
  2. Inyección: 2 POST a la API de ingesta (1 normal + 1 anómala por cantidad).
  3. Espera activa: E2E_WAIT_SECONDS (6 s por defecto) para que el projection worker
     actualice la Query DB.
  4. Verificación: agregados en store_daily_stats, watermark en sync_watermark
     y read model transactions en postgres-qry.
  5. Reporte: ✅ VALIDACIÓN EXITOSA / ❌ VALIDACIÓN FALLIDA (exit code 0 / 1).
"""

from __future__ import annotations

import os
import sys
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import psycopg2
import requests

API_URL = os.getenv("API_URL", "http://fastapi-ingest:8000").rstrip("/")
CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@postgres-cmd:5432/logisense_cmd"
)
QRY_DB_URL = os.getenv(
    "QRY_DB_URL", "postgresql://logisense:secret@postgres-qry:5432/logisense_qry"
)
WAIT_SECONDS = float(os.getenv("E2E_WAIT_SECONDS", "6"))
STORE_ID = os.getenv("E2E_STORE_ID", "TIENDA-A")

EXPECTED_TRANSACTIONS = 2
EXPECTED_REVENUE = Decimal("110.00")  # 1*10.00 + 5*20.00
EXPECTED_ANOMALIES = 1  # quantity >= 3
EXPECTED_MIN_WATERMARK = 2

STATS_SQL = """
SELECT total_transactions, total_revenue, anomaly_count
FROM store_daily_stats
WHERE store_id = %s
"""
WATERMARK_SQL = "SELECT last_processed_transaction_id FROM sync_watermark"
READ_MODEL_COUNT_SQL = "SELECT COUNT(*) FROM transactions"
EXPECTED_READ_MODEL_ROWS = 2

FAILURES: list[str] = []


# -----------------------------------------------------------------------------
# Utilidades de reporte
# -----------------------------------------------------------------------------
def title(text: str) -> None:
    print(f"\n{text}")


def ok(msg: str) -> None:
    print(f"  ✅ {msg}")


def fail(msg: str) -> None:
    print(f"  ❌ {msg}")
    FAILURES.append(msg)


def info(msg: str) -> None:
    print(f"  ·  {msg}")


# -----------------------------------------------------------------------------
# Acceso a datos
# -----------------------------------------------------------------------------
def run_sql(url: str, statements: list[str], label: str) -> None:
    info(f"{label}: conectando…")
    conn = psycopg2.connect(url, connect_timeout=10)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            for stmt in statements:
                cur.execute(stmt)
                info(f"OK → {stmt}")
    finally:
        conn.close()


def fetch_one(url: str, sql: str, params: tuple[Any, ...] = ()) -> tuple[Any, ...] | None:
    conn = psycopg2.connect(url, connect_timeout=10)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()
    finally:
        conn.close()


# -----------------------------------------------------------------------------
# Pasos
# -----------------------------------------------------------------------------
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


def build_payload(quantity: int, unit_price: float, product_id: str) -> dict[str, Any]:
    return {
        "transaction_id": str(uuid.uuid4()),
        "store_id": STORE_ID,
        "product_id": product_id,
        "quantity": quantity,
        "unit_price": unit_price,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def inject() -> None:
    title("[2/5] Inyección de transacciones")
    cases = [
        ("normal", build_payload(1, 10.0, "PROD-E2E-1")),
        ("anomalía por cantidad", build_payload(5, 20.0, "PROD-E2E-2")),
    ]
    for label, payload in cases:
        resp = requests.post(
            f"{API_URL}/api/v1/transactions", json=payload, timeout=20
        )
        if resp.status_code == 202:
            ok(f"POST {label} → 202 {resp.json()}")
        else:
            fail(f"POST {label} → {resp.status_code} {resp.text[:200]}")


def verify() -> None:
    title("[4/5] Verificación en postgres-qry")
    stats = fetch_one(QRY_DB_URL, STATS_SQL, (STORE_ID,))
    watermark_row = fetch_one(QRY_DB_URL, WATERMARK_SQL)
    read_model_row = fetch_one(QRY_DB_URL, READ_MODEL_COUNT_SQL)

    if stats is None:
        fail(f"No existe fila en store_daily_stats para store_id={STORE_ID}")
        return

    total_transactions, total_revenue, anomaly_count = stats
    watermark = watermark_row[0] if watermark_row else None
    read_model_rows = read_model_row[0] if read_model_row else 0

    info(
        f"store_daily_stats[{STORE_ID}] → total_transactions={total_transactions}, "
        f"total_revenue={total_revenue}, anomaly_count={anomaly_count}"
    )
    info(f"sync_watermark.last_processed_transaction_id={watermark}")
    info(f"transactions (read model qry) → {read_model_rows} fila(s)")

    if total_transactions == EXPECTED_TRANSACTIONS:
        ok(f"total_transactions == {EXPECTED_TRANSACTIONS}")
    else:
        fail(f"total_transactions esperado {EXPECTED_TRANSACTIONS}, obtenido {total_transactions}")

    revenue = Decimal(str(total_revenue)) if total_revenue is not None else None
    if revenue == EXPECTED_REVENUE:
        ok(f"total_revenue == {EXPECTED_REVENUE}")
    else:
        fail(f"total_revenue esperado {EXPECTED_REVENUE}, obtenido {total_revenue}")

    if anomaly_count == EXPECTED_ANOMALIES:
        ok(f"anomaly_count == {EXPECTED_ANOMALIES}")
    else:
        fail(f"anomaly_count esperado {EXPECTED_ANOMALIES}, obtenido {anomaly_count}")

    if watermark is not None and watermark >= EXPECTED_MIN_WATERMARK:
        ok(f"watermark ({watermark}) >= {EXPECTED_MIN_WATERMARK}")
    else:
        fail(f"watermark esperado >= {EXPECTED_MIN_WATERMARK}, obtenido {watermark}")

    if read_model_rows == EXPECTED_READ_MODEL_ROWS:
        ok(f"read model transactions == {EXPECTED_READ_MODEL_ROWS} filas")
    else:
        fail(
            f"read model transactions esperado {EXPECTED_READ_MODEL_ROWS}, "
            f"obtenido {read_model_rows}"
        )


def report() -> int:
    title("[5/5] Resultado")
    if FAILURES:
        print("\n❌ VALIDACIÓN FALLIDA\n")
        print("  Esperado:")
        print(
            f"    total_transactions={EXPECTED_TRANSACTIONS}, "
            f"total_revenue={EXPECTED_REVENUE}, "
            f"anomaly_count={EXPECTED_ANOMALIES}, "
            f"watermark>={EXPECTED_MIN_WATERMARK}, "
            f"read_model_rows={EXPECTED_READ_MODEL_ROWS}"
        )
        print("  Fallos detectados:")
        for item in FAILURES:
            print(f"    - {item}")
        return 1

    print("\n✅ VALIDACIÓN EXITOSA")
    print(
        f"   Pipeline CQRS OK: 2 transacciones ingeridas, $110.00 agregados, "
        f"1 anomalía detectada, watermark avanzado y read model sincronizado "
        f"(store_id={STORE_ID})."
    )
    return 0


def main() -> int:
    print("=" * 68)
    print("  VALIDACIÓN E2E · LogiSense · pipeline CQRS")
    print("=" * 68)
    info(f"API_URL   = {API_URL}")
    info(f"CMD_DB_URL= {CMD_DB_URL}")
    info(f"QRY_DB_URL= {QRY_DB_URL}")

    try:
        cleanup()
        inject()
        title(f"[3/5] Espera activa: {WAIT_SECONDS:.0f} s (projection worker)")
        time.sleep(WAIT_SECONDS)
        verify()
    except requests.exceptions.RequestException as exc:
        fail(f"Error HTTP contra la API ({API_URL}): {type(exc).__name__}: {exc}")
    except psycopg2.Error as exc:
        fail(f"Error de PostgreSQL: {type(exc).__name__}: {exc}")
    except Exception as exc:  # noqa: BLE001 - el reporte debe ser siempre claro
        fail(f"Error inesperado: {type(exc).__name__}: {exc}")

    return report()


if __name__ == "__main__":
    sys.exit(main())
