"""LogiSense Edge - Hilo de sincronización Store-and-Forward.

Cada SYNC_INTERVAL_S segundos hace un health check al centro (GET /health).
Si el centro responde 200, lee un batch de mensajes pendientes de SQLite y
los envía por POST al endpoint /ingest del centro, incluyendo los headers
OTel (traceparent) para preservar la trazabilidad en Jaeger.

Manejo de respuestas del centro:
  * 200 / 201 -> status='synced', synced_at=now()
  * 409 (conflicto/duplicado) -> status='synced' (idempotencia: ON CONFLICT
    DO NOTHING en transaction_id del centro)
  * 5xx o timeout -> retry_count++, last_error, status='pending' (queda para
    reintento con backoff exponencial: 2^retry_count segundos)
  * Centro inaccesible -> loguea "Centro inaccesible, modo offline activo"
    y no hace nada (los mensajes quedan en 'pending').
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from datetime import datetime, timezone
from typing import Any

import httpx
import structlog

from db import fetch_pending, mark_synced, mark_failed, DB_PATH as DEFAULT_DB_PATH

log = structlog.get_logger("edge-sync")


class SyncTask:
    def __init__(
        self,
        center_url: str,
        source_node_id: str,
        interval_s: int = 10,
        batch_size: int = 10,
        db_path: str | None = None,
    ) -> None:
        self.center_url = center_url.rstrip("/")
        self.source_node_id = source_node_id
        self.interval_s = interval_s
        self.batch_size = batch_size
        self.db_path = db_path or DEFAULT_DB_PATH
        self._stop = asyncio.Event()

    def stop(self) -> None:
        self._stop.set()

    async def _center_reachable(self, http: httpx.AsyncClient) -> bool:
        """Devuelve True si el centro responde 200 en /health."""
        try:
            resp = await http.get(
                f"{self.center_url}/health", timeout=5.0
            )
            return resp.status_code == 200
        except (httpx.RequestError, httpx.HTTPStatusError, Exception):
            return False

    async def _sync_one(self, http: httpx.AsyncClient, msg: dict[str, Any]) -> None:
        """Envía un mensaje al centro y actualiza su estado en SQLite."""
        import uuid

        row_id = msg["id"]
        tx_id = msg["transaction_id"]
        trace_id = msg["trace_id"]
        source_node_id = msg["source_node_id"]
        payload = msg["payload"]
        retry_count = int(msg.get("retry_count", 0) or 0)

        # Construir headers OTel (traceparent) para propagar la traza.
        traceparent = f"00-{trace_id}-{uuid.uuid4().hex[:16]}-01"
        headers = {
            "traceparent": traceparent,
            "X-Source-Node-ID": source_node_id,
            "Content-Type": "application/json",
        }

        body = {
            "transaction_id": tx_id,
            "store_id": payload.get("store_id", ""),
            "product_id": payload.get("product_id", ""),
            "quantity": payload.get("quantity", 0),
            "unit_price": payload.get("unit_price", 0.0),
        }
        if payload.get("timestamp"):
            body["timestamp"] = payload["timestamp"]

        try:
            resp = await http.post(
                f"{self.center_url}/api/v1/transactions",
                json=body,
                headers=headers,
                timeout=30.0,
            )

            if resp.status_code in (200, 201, 202):
                mark_synced(row_id, self.db_path)
                log.info(
                    "mensaje_sincronizado",
                    transaction_id=tx_id,
                    status_code=resp.status_code,
                )
            elif resp.status_code == 409:
                # Duplicado: el centro ya lo tiene (ON CONFLICT DO NOTHING).
                # Considerarlo como sincronizado (idempotencia).
                mark_synced(row_id, self.db_path)
                log.warning(
                    "mensaje_duplicado_ignorado_centro",
                    transaction_id=tx_id,
                    status_code=resp.status_code,
                )
            else:
                # 5xx u otro error del servidor: reintentar con backoff.
                new_retry = retry_count + 1
                error = f"HTTP {resp.status_code}: {resp.text[:200]}"
                mark_failed(row_id, new_retry, error, self.db_path)
                log.warning(
                    "centro_error_reintentando",
                    transaction_id=tx_id,
                    status_code=resp.status_code,
                    retry_count=new_retry,
                    error=error,
                )
        except (httpx.TimeoutException, httpx.ConnectError, httpx.RequestError) as exc:
            new_retry = retry_count + 1
            error = f"{type(exc).__name__}: {str(exc)[:200]}"
            mark_failed(row_id, new_retry, error, self.db_path)
            log.warning(
                "centro_inaccesible_reintentando",
                transaction_id=tx_id,
                retry_count=new_retry,
                error=error,
            )
        except Exception as exc:  # pylint: disable=broad-except
            new_retry = retry_count + 1
            error = f"{type(exc).__name__}: {str(exc)[:200]}"
            mark_failed(row_id, new_retry, error, self.db_path)
            log.error(
                "error_sincronizando",
                transaction_id=tx_id,
                retry_count=new_retry,
                error=error,
            )

    async def _should_retry(self, msg: dict[str, Any]) -> bool:
        """Backoff exponencial: no reintentar hasta que pase 2^retry_count s."""
        retry_count = int(msg.get("retry_count", 0) or 0)
        if retry_count == 0:
            return True
        last_error = msg.get("last_error") or ""
        # No tenemos timestamp del último intento, usamos created_at + backoff.
        # Para simplicidad, si retry_count > 0, esperamos 2^retry_count segundos
        # desde la creación. En producción se guardaría last_attempt_at.
        created_at_str = msg.get("created_at") or ""
        try:
            created_at = datetime.fromisoformat(created_at_str.replace("Z", "+00:00"))
        except Exception:
            return True
        backoff_s = 2 ** min(retry_count, 10)  # cap a 2^10 = 1024s
        elapsed = (datetime.now(timezone.utc) - created_at).total_seconds()
        return elapsed >= backoff_s

    async def run(self) -> None:
        """Bucle principal de sincronización."""
        log.info(
            "sync_task_arrancado",
            center_url=self.center_url,
            interval_s=self.interval_s,
            batch_size=self.batch_size,
        )
        async with httpx.AsyncClient() as http:
            while not self._stop.is_set():
                try:
                    reachable = await self._center_reachable(http)
                except Exception as exc:  # pylint: disable=broad-except
                    reachable = False
                    log.error("health_check_error", error=str(exc))

                if not reachable:
                    log.warning(
                        "centro_inaccesible_modo_offline",
                        center_url=self.center_url,
                    )
                    await asyncio.sleep(self.interval_s)
                    continue

                # Centro alcanzable: leer pendientes y sincronizar.
                pendings = fetch_pending(db_path=self.db_path, batch_size=self.batch_size)
                if not pendings:
                    await asyncio.sleep(self.interval_s)
                    continue

                log.info(
                    "sincronizando_lote",
                    cantidad=len(pendings),
                )

                for msg in pendings:
                    if self._stop.is_set():
                        break
                    try:
                        if await self._should_retry(msg):
                            await self._sync_one(http, msg)
                        else:
                            log.debug(
                                "mensaje_en_backoff",
                                transaction_id=msg["transaction_id"],
                                retry_count=int(msg.get("retry_count", 0) or 0),
                            )
                    except Exception as exc:  # pylint: disable=broad-except
                        log.error(
                            "error_procesando_mensaje",
                            transaction_id=msg.get("transaction_id"),
                            error=str(exc),
                        )

                await asyncio.sleep(self.interval_s)

        log.info("sync_task_detenido")
