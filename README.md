# LogiSense

[![Python 3.11](https://img.shields.io/badge/Python-3.11-blue.svg)](https://python.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-latest-green.svg)](https://fastapi.tiangolo.com)
[![Redis Streams](https://img.shields.io/badge/Redis-Streams-red.svg)](https://redis.io)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-blue.svg)](https://postgresql.org)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED.svg)](https://docker.com)
[![CQRS](https://img.shields.io/badge/Pattern-CQRS-orange.svg)](https://martinfowler.com/bliki/CQRS.html)
[![Event-Driven](https://img.shields.io/badge/Style-Event--Driven-purple.svg)](https://www.enterpriseintegrationpatterns.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)
[![Nivel 2: Resiliency](https://img.shields.io/badge/Nivel-2%3A%20Resiliency-blue.svg)](https://github.com/AAbeijon1/logisense/releases/tag/v2.0.0)
[![Nivel 3: Multi-Agent](https://img.shields.io/badge/Nivel-3%3A%20Multi--Agent-green.svg)](https://github.com/AAbeijon1/logisense/releases/tag/v3.0.0)

Event-driven CQRS system for autonomous retail replenishment with real-time anomaly detection. POS transactions are ingested through a FastAPI API, published to Redis Streams, persisted to a Command database with AI-powered anomaly detection, then projected to a Query database for read-optimized consumption via Streamlit and Metabase.

---

## The Problem

Retail replenishment systems need to detect anomalous POS transactions (unusual quantities, prices, or patterns) in real time to prevent stockouts, overstocking, and fraud. A traditional monolithic database couples read and write workloads: a heavy analytical dashboard query can lock tables and stall incoming POS writes, and fire-and-forget event publishing loses transactions when consumers are down. LogiSense separates concerns so that write throughput and read analytics never block each other, and no event is ever lost.

---

## Architecture

```mermaid
graph TD
    subgraph Sources
        POS[POS Transaction Simulator]
    end
    subgraph WriteSide["Write Side (Commands)"]
        API[FastAPI Ingest API :8000]
        RS[(Redis Streams: transactions:raw)]
        W1[Consumer Worker: persist + AI anomaly]
        CMD[(PostgreSQL Command DB :5434)]
    end
    subgraph ReadSide["Read Side (Queries)"]
        PW[Projection Worker: watermark sync]
        QRY[(PostgreSQL Query DB :5433)]
    end
    subgraph Consumption
        ST[Streamlit Dashboard :8501]
        MB[Metabase :3000]
    end
    POS -->|POST| API
    API -->|XADD| RS
    RS -->|XREADGROUP| W1
    W1 -->|INSERT idempotent| CMD
    W1 -.->|OpenRouter| LLM[AI Insight]
    CMD -->|poll by watermark| PW
    PW -->|UPSERT aggregates| QRY
    QRY --> ST
    QRY --> MB
```

### Data flow

## Architecture Diagram

![Arquitectura LogiSense](Arquitectura_LogiSense_-_Slide_1.png)

![Arquitectura y Stack Tecnológico](Arquitectura_y_stack_tecnológico.png)



1. **POS simulator** sends a transaction via `POST /ingest` to the FastAPI ingest API.
2. The API validates the payload and **XADD**s the event to Redis Streams (`transactions:raw`).
3. The **Consumer Worker** reads with `XREADGROUP`, persists the command idempotently to the Command DB, runs the deterministic anomaly rule, and requests an AI insight from OpenRouter (optional, non-blocking).
4. The **Projection Worker** polls the Command DB by watermark and upserts denormalized aggregates into the Query DB.
5. **Streamlit** and **Metabase** read only from the Query DB for dashboards and BI.

---

## Key Architectural Concepts

| Concept | Problem it solves | Trade-off assumed |
|---|---|---|
| **CQRS** | Read and write workloads have different SLAs; coupling them causes contention. | Eventual consistency between Command and Query DBs. |
| **Redis Streams + Consumer Groups** | Durable, ordered event bus with replay and at-least-once delivery. | An extra infrastructure component to operate. |
| **Watermarking** | Projection worker resumes after a crash without missing or duplicating events. | Polling latency (5s default) instead of push-based notifications. |
| **Idempotency (`ON CONFLICT`)** | Reprocessing the same stream event never creates duplicate commands. | Slightly more complex insert logic; depends on a unique constraint. |
| **Eventual Consistency** | Read models may lag behind writes by seconds. | Dashboard may show stale data for a few polling cycles. |
| **AI in the edge (OpenRouter)** | Natural-language anomaly insights without blocking the data pipeline. | If OpenRouter is unreachable, `anomaly_insight` is `NULL` and the pipeline continues. |---

## Nivel 2 — Circuit Breaker Distribuido + Observabilidad + Centro de Resiliencia

`v2.0.0` añade resiliencia operativa al pipeline CQRS para que ninguna caída de dependencia externa bloquee el procesamiento de POS.

### Circuit Breaker distribuido (OpenRouter)

El **Consumer Worker** protege las llamadas a OpenRouter con un Circuit Breaker de tres estados (`CLOSED` / `OPEN` / `HALF_OPEN`) cuyo estado vive **100% en Redis** (claves atómicas `cb:state` y `cb:failures`). Esto permite que **3 réplicas de worker** compartan el mismo circuito sin thundering herd.

| Estado | Comportamiento |
|---|---|
| `CLOSED` | Llamadas normales; los fallos se cuentan en `cb:failures`. |
| `OPEN` | Fast-fail inmediato, sin llamada de red. TTL de `CB_RECOVERY_TIMEOUT`. |
| `HALF_OPEN` | Un solo worker (ganador de `SET NX`) ejecuta la llamada de prueba; los demás usan fallback. |

Si OpenRouter cae, el circuito se abre, las llamadas fallan rápido (`<1s`) y `anomaly_insight` se guarda como `NULL` — **el pipeline nunca se detiene**. `XACK` siempre se ejecuta.

### Observabilidad

El estado del circuito se publica en Redis (`logisense:health:circuit_breaker`) solo al cambiar de estado. El dashboard Streamlit lo lee con `@st.cache_data(ttl=3)` y muestra:
- Badge global: 🟢 CLOSED / 🟡 HALF_OPEN / 🔴 OPEN
- Fallos consecutivos, worker activo, última transición
- Transacciones en modo degradado (últimos 5 min)

### Centro de Resiliencia (pestaña #5 del dashboard)

Tres secciones:
1. **Estado Global** — badge visual grande + meta cards de estado del CB
2. **Evidencia de Función** — contador de transacciones degradadas + tabla de últimas 3 con fallback
3. **Visualización del Clúster** — 3 réplicas de worker compartiendo el mismo estado de Circuit Breaker

### Tests E2E (4 tests, todos ✅)

| Test | Qué verifica |
|---|---|
| `test_circuit_breaker_e2e.py` | CLOSED → OPEN → HALF_OPEN → CLOSED, XACK siempre |
| `test_observability_e2e.py` | Publicación en Redis, lectura desde Streamlit |
| `test_distributed_cb_e2e.py` | 3 workers, thundering herd, 1 ganador SET NX |
| `test_frontend_observability_e2e.py` | Degradación y recuperación desde el dashboard |



### Diagramas de arquitectura (Nivel 2)

![Arquitectura y Stack de Software](Arquitectura_y_Stack_de_Software.png)

![LogiSense Blueprint Arquitectónico](LogiSense_Blueprint_Arquitectónico_-_Slide_1.png)

#
---

## License

MIT © 2026 AAbeijon1. See [LICENSE](./LICENSE) for details.
