"""Circuit Breaker distribuido (estado atómico en Redis) para dependencias externas.

Estados:
  CLOSED   -> llamadas normales; los fallos se contan en cb:failures.
  OPEN     -> rechazo inmediato (fast-fail) sin tocar la red. TTL de
              CB_RECOVERY_TIMEOUT segundos.
  HALF_OPEN -> solo UN worker (ganador de SET NX) ejecuta la llamada de
              prueba. Los demás leen HALF_OPEN y usan fallback hasta que
              el estado vuelva a CLOSED o OPEN.

Claves Redis:
  cb:state            -> string: CLOSED | OPEN | HALF_OPEN
  cb:failures         -> integer: contador de fallos consecutivos
  logisense:health:circuit_breaker -> JSON para el dashboard (solo lectura)

Disenado para escalabilidad horizontal: múltiples workers comparten el mismo
estado en Redis, evitando el "Thundering Herd" al recuperar el servicio.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any, Callable, Optional

from redis.asyncio import Redis

log = logging.getLogger(__name__)

CB_STATE_KEY = "cb:state"
CB_FAILURES_KEY = "cb:failures"
CB_HEALTH_KEY = "logisense:health:circuit_breaker"


class CircuitBreakerError(Exception):
    """Se lanza cuando el circuito rechaza la llamada (fast-fail o HALF_OPEN ocupado)."""


class CircuitBreaker:
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"

    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout: float = 15.0,
        timeout_seconds: float = 3.0,
        worker_id: str = "worker-1",
        redis: Optional[Redis] = None,
        health_key: str = CB_HEALTH_KEY,
    ) -> None:
        self.failure_threshold = int(failure_threshold)
        self.recovery_timeout = float(recovery_timeout)
        self.timeout_seconds = float(timeout_seconds)
        self._worker_id = worker_id
        self._redis = redis
        self._health_key = health_key

    # ------------------------------------------------------------------ #
    # Operaciones atómicas contra Redis
    # ------------------------------------------------------------------ #
    async def _get_state(self) -> Optional[str]:
        """Devuelve el estado actual almacenado en Redis (o None si no existe)."""
        if self._redis is None:
            return self.CLOSED
        raw = await self._redis.get(CB_STATE_KEY)
        if raw is None:
            return None
        return raw.decode() if isinstance(raw, bytes) else raw

    async def _get_failures(self) -> int:
        if self._redis is None:
            return 0
        raw = await self._redis.get(CB_FAILURES_KEY)
        if raw is None:
            return 0
        return int(raw) if not isinstance(raw, bytes) else int(raw.decode())

    async def _publish_health(self) -> None:
        """Escribe el estado global en Redis para el dashboard (solo lectura).

        Se escribe en cada transición de estado para que Streamlit pueda
        mostrar el badge visual en tiempo real.
        """
        if self._redis is None:
            return
        state = await self._get_state()
        failures = await self._get_failures()
        payload = {
            "state": state or self.CLOSED,
            "last_transition_at": datetime.now(timezone.utc).isoformat(),
            "consecutive_failures": failures,
            "worker_id": self._worker_id,
        }
        try:
            await self._redis.set(self._health_key, json.dumps(payload))
        except Exception as exc:  # nunca romper el pipeline por observabilidad
            log.warning("No se pudo publicar salud del CB en Redis: %s", exc)

    # ------------------------------------------------------------------ #
    # API principal
    # ------------------------------------------------------------------ #
    async def call(self, func: Callable[[], Any]) -> Any:
        """Ejecuta `func` (async) respetando el estado distribuido del circuito.

        Flujo:
          1. Leer cb:state.
          2. Si OPEN -> CircuitBreakerError inmediato (fast-fail).
          3. Si no existe (TTL de OPEN expiró) -> carrera por HALF_OPEN:
             - SET cb:state HALF_OPEN NX EX recovery_timeout.
             - Si OK: este worker hace la llamada de prueba.
             - Si no OK: otro worker ya ganó; usar fallback.
          4. Si CLOSED o HALF_OPEN (ganamos el NX) -> ejecutar func.
          5. Exito: si venimos de HALF_OPEN -> CLOSED + resetear fallos a 0.
          6. Fallo: INCR cb:failures; si >= umbral -> OPEN con TTL.
        """
        state = await self._get_state()

        # ---- Evaluación antes de llamar ----
        if state == self.OPEN:
            raise CircuitBreakerError("circuito OPEN: fast-fail")

        if state is None:
            # TTL de OPEN expiró: carrera por pasar a HALF_OPEN.
            acquired = await self._redis.set(
                CB_STATE_KEY, self.HALF_OPEN,
                nx=True, ex=int(self.recovery_timeout),
            )
            if not acquired:
                # Otro worker ganó la carrera de HALF_OPEN.
                raise CircuitBreakerError(
                    "circuito HALF_OPEN ocupado por otro worker"
                )
            log.info("Worker %s ganó la carrera HALF_OPEN", self._worker_id)

        # ---- Ejecutar la llamada ----
        try:
            result = await asyncio.wait_for(func(), timeout=self.timeout_seconds)
        except Exception as exc:
            await self._record_failure()
            raise
        else:
            await self._record_success()
            return result

    # ------------------------------------------------------------------ #
    # Transiciones atómicas
    # ------------------------------------------------------------------ #
    async def _record_failure(self) -> None:
        if self._redis is None:
            return
        count = await self._redis.incr(CB_FAILURES_KEY)
        if count >= self.failure_threshold:
            await self._redis.set(
                CB_STATE_KEY, self.OPEN, ex=int(self.recovery_timeout)
            )
            log.warning(
                "Circuito distribuido ABIERTO (OPEN) tras %d fallos", count
            )
        await self._publish_health()

    async def _record_success(self) -> None:
        if self._redis is None:
            return
        current = await self._get_state()
        if current == self.HALF_OPEN:
            await self._redis.set(CB_STATE_KEY, self.CLOSED)
            await self._redis.set(CB_FAILURES_KEY, 0)
            log.info("Circuito distribuido CERRADO (CLOSED): recuperacion exitosa")
        await self._publish_health()

    async def reset(self) -> None:
        """Limpia el estado distribuido. Útil en tests."""
        if self._redis is None:
            return
        await self._redis.delete(
            CB_STATE_KEY, CB_FAILURES_KEY, self._health_key
        )
