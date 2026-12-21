"""LogiSense - Projection Worker (postgres-cmd -> postgres-qry).

Cada PROJECTION_POLL_INTERVAL_S segundos:
  1. Lee el watermark (sync_watermark.last_processed_transaction_id) de postgres-qry.
  2. Trae de postgres-cmd las transactions con id > watermark (lote de PROJECTION_BATCH_SIZE).
  3. Agrupa por (store_id, fecha UTC) y aplica UPSERT incremental en store_daily_stats.
  4. UPSERT del read model transactions en postgres-qry (para el dashboard).
  5. Avanza sync_watermark al id máximo del lote.
  6. Reconcilia anomaly_insight de anomalías cuyo insight de IA llegó después
     de haber proyectado la transacción (NULL -> texto sin tocar los agregados).

Exactamente-una-vez: los UPSERT y el avance del watermark van en la MISMA
transacción de postgres-qry. Además el watermark se bloquea con
SELECT ... FOR UPDATE y se revalida contra el leído al inicio del ciclo:
  - si el proceso muere a mitad del lote -> rollback completo, se reprocesa entero;
  - si dos instancias corren a la vez -> la segunda descarta su lote y no duplica;
  - si se reinicia el worker -> el watermark persistido evita reprocesar.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
from datetime import timezone
from decimal import Decimal

import asyncpg
from dotenv import load_dotenv

load_dotenv()

CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@postgres-cmd:5432/logisense_cmd"
)
QRY_DB_URL = os.getenv(
    "QRY_DB_URL", "postgresql://logisense:secret@postgres-qry:5432/logisense_qry"
)
POLL_INTERVAL_S = float(os.getenv("PROJECTION_POLL_INTERVAL_S", "5"))
BATCH_SIZE = int(os.getenv("PROJECTION_BATCH_SIZE", "100"))
INSIGHT_RECONCILE_LIMIT = int(os.getenv("PROJECTION_INSIGHT_RECONCILE_LIMIT", "200"))

# Misma regla de anomalía que el worker de ingesta.
ANOMALY_QUANTITY_MIN = 3
ANOMALY_PRICE_MIN = Decimal("50")

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [projection] %(message)s",
)
log = logging.getLogger(__name__)

SELECT_WATERMARK_SQL = """
SELECT last_processed_transaction_id FROM sync_watermark WHERE id = 1
"""
LOCK_WATERMARK_SQL = """
SELECT last_processed_transaction_id FROM sync_watermark WHERE id = 1 FOR UPDATE
"""
ENSURE_WATERMARK_SQL = """
INSERT INTO sync_watermark (id, last_processed_transaction_id)
VALUES (1, $1)
ON CONFLICT (id) DO NOTHING
"""
UPDATE_WATERMARK_SQL = """
UPDATE sync_watermark SET last_processed_transaction_id = $1 WHERE id = 1
"""
SELECT_NEW_TRANSACTIONS_SQL = """
SELECT id, transaction_id, store_id, product_id, quantity, unit_price,
       anomaly_insight, "timestamp"
FROM transactions
WHERE id > $1
ORDER BY id ASC
LIMIT $2
"""
UPSERT_STATS_SQL = """
INSERT INTO store_daily_stats
    (store_id, stats_date, total_transactions, total_revenue, anomaly_count, last_updated)
VALUES ($1, $2, $3, $4, $5, NOW())
ON CONFLICT (store_id, stats_date) DO UPDATE SET
    total_transactions = store_daily_stats.total_transactions + EXCLUDED.total_transactions,
    total_revenue      = store_daily_stats.total_revenue + EXCLUDED.total_revenue,
    anomaly_count      = store_daily_stats.anomaly_count + EXCLUDED.anomaly_count,
    last_updated       = NOW()
"""
UPSERT_READ_MODEL_SQL = """
INSERT INTO transactions
    (id, transaction_id, store_id, product_id, quantity, unit_price,
     "timestamp", anomaly_insight, projected_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
ON CONFLICT (transaction_id) DO UPDATE SET
    anomaly_insight = COALESCE(EXCLUDED.anomaly_insight, transactions.anomaly_insight),
    projected_at    = NOW()
"""
SELECT_PENDING_INSIGHT_IDS_SQL = """
SELECT id FROM transactions
WHERE anomaly_insight IS NULL
  AND (quantity >= $1 OR unit_price > $2)
ORDER BY id DESC
LIMIT $3
"""
SELECT_INSIGHTS_BY_IDS_SQL = """
SELECT id, anomaly_insight
FROM transactions
WHERE id = ANY($1::int[]) AND anomaly_insight IS NOT NULL
"""
UPDATE_READ_MODEL_INSIGHT_SQL = """
UPDATE transactions
SET anomaly_insight = $2, projected_at = NOW()
WHERE id = $1 AND anomaly_insight IS NULL
"""


# -----------------------------------------------------------------------------
# Lógica de proyección
# -----------------------------------------------------------------------------
async def read_watermark(qry_pool: asyncpg.Pool) -> int:
    value = await qry_pool.fetchval(SELECT_WATERMARK_SQL)
    return int(value) if value is not None else 0


def _is_anomaly(quantity: int, unit_price: Decimal) -> int:
    return int(quantity >= ANOMALY_QUANTITY_MIN or unit_price > ANOMALY_PRICE_MIN)


async def project_once(cmd_pool: asyncpg.Pool, qry_pool: asyncpg.Pool) -> int:
    """Proyecta un lote. Devuelve cuántas transacciones aplicó (0 si no había)."""
    watermark = await read_watermark(qry_pool)
    rows = await cmd_pool.fetch(SELECT_NEW_TRANSACTIONS_SQL, watermark, BATCH_SIZE)
    if not rows:
        return 0

    async with qry_pool.acquire() as conn:
        async with conn.transaction():
            # Bloquea la fila de watermark durante toda la transacción.
            locked = await conn.fetchval(LOCK_WATERMARK_SQL)
            if locked is None:
                await conn.execute(ENSURE_WATERMARK_SQL, watermark)
                locked = await conn.fetchval(LOCK_WATERMARK_SQL)
            if locked != watermark:
                log.info(
                    "Watermark movido por otro worker (%s -> %s); se descarta el lote de %d",
                    watermark,
                    locked,
                    len(rows),
                )
                return 0

            for row in rows:
                # Fecha del día en UTC (independiente del TimeZone del servidor).
                stats_date = row["timestamp"].astimezone(timezone.utc).date()
                quantity: int = row["quantity"]
                unit_price: Decimal = row["unit_price"]
                revenue: Decimal = unit_price * quantity
                anomaly = _is_anomaly(quantity, unit_price)
                await conn.execute(
                    UPSERT_READ_MODEL_SQL,
                    row["id"],
                    row["transaction_id"],
                    row["store_id"],
                    row["product_id"],
                    quantity,
                    unit_price,
                    row["timestamp"],
                    row["anomaly_insight"],
                )
                await conn.execute(
                    UPSERT_STATS_SQL,
                    row["store_id"],
                    stats_date,
                    1,  # una transacción
                    revenue,
                    anomaly,
                )

            new_watermark = rows[-1]["id"]
            await conn.execute(UPDATE_WATERMARK_SQL, new_watermark)

    log.info(
        "Lote proyectado: %d transacciones, watermark %d -> %d",
        len(rows),
        watermark,
        new_watermark,
    )
    return len(rows)


async def reconcile_insights(cmd_pool: asyncpg.Pool, qry_pool: asyncpg.Pool) -> int:
    """Propaga a postgres-qry insights de IA que llegaron tarde (idempotente)."""
    pending = await qry_pool.fetch(
        SELECT_PENDING_INSIGHT_IDS_SQL,
        ANOMALY_QUANTITY_MIN,
        ANOMALY_PRICE_MIN,
        INSIGHT_RECONCILE_LIMIT,
    )
    if not pending:
        return 0

    ids = [row["id"] for row in pending]
    updates = await cmd_pool.fetch(SELECT_INSIGHTS_BY_IDS_SQL, ids)
    if not updates:
        return 0

    async with qry_pool.acquire() as conn:
        async with conn.transaction():
            for row in updates:
                await conn.execute(
                    UPDATE_READ_MODEL_INSIGHT_SQL, row["id"], row["anomaly_insight"]
                )

    log.info(
        "Insights reconciliados: %d de %d anomalías pendientes",
        len(updates),
        len(ids),
    )
    return len(updates)


# -----------------------------------------------------------------------------
# Conexiones
# -----------------------------------------------------------------------------
async def connect_pool(dsn: str, label: str) -> asyncpg.Pool | None:
    try:
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2, timeout=5)
        log.info("Conectado a %s", label)
        return pool
    except (asyncpg.PostgresError, OSError, asyncio.TimeoutError) as exc:
        log.warning("%s no disponible (%s: %s)", label, type(exc).__name__, exc)
        return None


async def discard_pool(pool: asyncpg.Pool | None) -> None:
    """Cierra forzado (tras un error) para recrear limpio en el próximo ciclo."""
    if pool is None:
        return
    with contextlib.suppress(Exception):
        pool.terminate()
        await asyncio.wait_for(pool.wait_closed(), timeout=5)


async def wait_or_stop(stop: asyncio.Event, seconds: float) -> None:
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(stop.wait(), timeout=seconds)


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    log.info(
        "Projection worker arrancando: poll=%ss batch=%d", POLL_INTERVAL_S, BATCH_SIZE
    )

    cmd_pool: asyncpg.Pool | None = None
    qry_pool: asyncpg.Pool | None = None
    try:
        while not stop.is_set():
            try:
                if cmd_pool is None:
                    cmd_pool = await connect_pool(CMD_DB_URL, "postgres-cmd")
                if qry_pool is None:
                    qry_pool = await connect_pool(QRY_DB_URL, "postgres-qry")
                if cmd_pool is not None and qry_pool is not None:
                    await project_once(cmd_pool, qry_pool)
                    await reconcile_insights(cmd_pool, qry_pool)
            except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, asyncio.TimeoutError) as exc:
                log.error(
                    "Error de BD en la proyección (%s: %s); se reintenta en %ss",
                    type(exc).__name__,
                    exc,
                    POLL_INTERVAL_S,
                )
                await discard_pool(cmd_pool)
                await discard_pool(qry_pool)
                cmd_pool = None
                qry_pool = None
            await wait_or_stop(stop, POLL_INTERVAL_S)
    finally:
        for pool in (cmd_pool, qry_pool):
            if pool is not None:
                with contextlib.suppress(Exception):
                    await pool.close()
        log.info("Projection worker detenido.")


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
