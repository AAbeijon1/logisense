"""LogiSense Edge - Capa de acceso a datos (SQLite WAL).

Gestiona la cola local de transacciones pendientes de sincronizar con el
centro. Usa SQLite en modo WAL para concurrencia y resiliencia offline.

Tablas:
  * queue_local: cola store-and-forward de transacciones pendientes.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

DB_PATH = Path(__file__).resolve().parent / "edge_queue.sqlite"

CREATE_QUEUE_SQL = """
CREATE TABLE IF NOT EXISTS queue_local (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    transaction_id TEXT UNIQUE NOT NULL,
    trace_id TEXT NOT NULL,
    source_node_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT DEFAULT 'pending',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    synced_at TIMESTAMP,
    retry_count INTEGER DEFAULT 0,
    last_error TEXT
);
"""

CREATE_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_queue_local_status
    ON queue_local (status);
CREATE INDEX IF NOT EXISTS idx_queue_local_transaction_id
    ON queue_local (transaction_id);
"""


def get_connection(db_path: str | Path | None = None) -> sqlite3.Connection:
    """Abre una conexión a SQLite con pragmas WAL y busy_timeout."""
    path = str(db_path or DB_PATH)
    conn = sqlite3.connect(path, timeout=30.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def init_db(db_path: str | Path | None = None) -> None:
    """Inicializa el esquema de la cola local si no existe."""
    conn = get_connection(db_path)
    try:
        conn.executescript(CREATE_QUEUE_SQL)
        conn.executescript(CREATE_INDEX_SQL)
        conn.commit()
    finally:
        conn.close()


def enqueue(
    transaction_id: str,
    trace_id: str,
    source_node_id: str,
    payload: dict[str, Any],
    db_path: str | Path | None = None,
) -> int:
    """Inserta un mensaje en la cola local con status 'pending'.

    Si el transaction_id ya existe (reingesta para prueba de idempotencia),
    se actualiza la fila existente a status='pending' para que se reintente
    la sincronización. Devuelve el id de la fila.
    """
    import json

    conn = get_connection(db_path)
    try:
        # Intentar insertar; si ya existe, actualizar a pending para reintento.
        cur = conn.execute(
            """
            INSERT INTO queue_local
                (transaction_id, trace_id, source_node_id, payload, status)
            VALUES (?, ?, ?, ?, 'pending')
            ON CONFLICT(transaction_id) DO UPDATE SET
                trace_id = excluded.trace_id,
                source_node_id = excluded.source_node_id,
                payload = excluded.payload,
                status = 'pending',
                synced_at = NULL,
                retry_count = 0,
                last_error = NULL
            """,
            (
                transaction_id,
                trace_id,
                source_node_id,
                json.dumps(payload, ensure_ascii=False),
            ),
        )
        conn.commit()
        # Obtener el id de la fila (ya existente o nueva).
        cur2 = conn.execute(
            "SELECT id FROM queue_local WHERE transaction_id = ?",
            (transaction_id,),
        )
        row = cur2.fetchone()
        return int(row[0]) if row else int(cur.lastrowid)
    finally:
        conn.close()


def fetch_pending(
    db_path: str | Path | None = None, batch_size: int = 10
) -> list[dict[str, Any]]:
    """Lee hasta `batch_size` mensajes con status 'pending' ordenados por creado."""
    import json

    conn = get_connection(db_path)
    try:
        cur = conn.execute(
            """
            SELECT id, transaction_id, trace_id, source_node_id, payload,
                   status, retry_count, last_error
            FROM queue_local
            WHERE status = 'pending'
            ORDER BY created_at ASC
            LIMIT ?
            """,
            (batch_size,),
        )
        rows = cur.fetchall()
    finally:
        conn.close()

    return [
        {
            "id": r[0],
            "transaction_id": r[1],
            "trace_id": r[2],
            "source_node_id": r[3],
            "payload": json.loads(r[4]),
            "status": r[5],
            "retry_count": r[6],
            "last_error": r[7],
        }
        for r in rows
    ]


def mark_synced(
    row_id: int, db_path: str | Path | None = None
) -> None:
    """Marca un mensaje como sincronizado (status='synced')."""
    conn = get_connection(db_path)
    try:
        conn.execute(
            """
            UPDATE queue_local
            SET status = 'synced', synced_at = CURRENT_TIMESTAMP
            WHERE id = ?
            """,
            (row_id,),
        )
        conn.commit()
    finally:
        conn.close()


def mark_failed(
    row_id: int,
    retry_count: int,
    last_error: str,
    db_path: str | Path | None = None,
) -> None:
    """Incrementa retry_count, guarda el error y deja status='pending' para reintento."""
    conn = get_connection(db_path)
    try:
        conn.execute(
            """
            UPDATE queue_local
            SET status = 'pending',
                retry_count = ?,
                last_error = ?
            WHERE id = ?
            """,
            (retry_count, last_error, row_id),
        )
        conn.commit()
    finally:
        conn.close()


def count_by_status(
    status: str, db_path: str | Path | None = None
) -> int:
    """Cuenta cuántos filas tienen el status dado."""
    conn = get_connection(db_path)
    try:
        cur = conn.execute(
            "SELECT COUNT(*) FROM queue_local WHERE status = ?",
            (status,),
        )
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def count_all(db_path: str | Path | None = None) -> int:
    """Cuenta el total de filas en la cola."""
    conn = get_connection(db_path)
    try:
        cur = conn.execute("SELECT COUNT(*) FROM queue_local")
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def get_all_statuses(db_path: str | Path | None = None) -> list[tuple[str, str]]:
    """Devuelve lista de (transaction_id, status) para depuración."""
    conn = get_connection(db_path)
    try:
        cur = conn.execute(
            "SELECT transaction_id, status FROM queue_local ORDER BY created_at ASC"
        )
        return cur.fetchall()
    finally:
        conn.close()
