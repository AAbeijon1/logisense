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
[![Nivel 4: MLOps](https://img.shields.io/badge/Nivel-4%3A%20MLOps-purple.svg)](https://github.com/AAbeijon1/logisense/releases/tag/v4.0.0)
[![Nivel 5: Edge + Multi-tenant](https://img.shields.io/badge/Nivel-5%3A%20Edge%20%2B%20Multi--tenant-red.svg)](https://github.com/AAbeijon1/logisense/releases/tag/v5.0.0)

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

1. **POS simulator** sends a transaction via `POST /ingest` to the FastAPI ingest API.
2. The API validates the payload and **XADD**s the event to Redis Streams (`transactions:raw`).
3. The **Consumer Worker** reads with `XREADGROUP`, persists the command idempotently to the Command DB, runs the deterministic anomaly rule, and requests an AI insight from OpenRouter (optional, non-blocking).
4. The **Projection Worker** polls the Command DB by watermark and upserts denormalized aggregates into the Query DB.
5. **Streamlit** and **Metabase** read only from the Query DB for dashboards and BI.

---

## Architecture Diagram

![Arquitectura LogiSense](Arquitectura_LogiSense_-_Slide_1.png)

![Arquitectura y Stack Tecnológico](Arquitectura_y_stack_tecnológico.png)

### Diagramas adicionales (Nivel 2)

![Arquitectura y Stack de Software](Arquitectura_y_Stack_de_Software.png)

![LogiSense Blueprint Arquitectónico](LogiSense_Blueprint_Arquitectónico_-_Slide_1.png)

---

## Key Architectural Concepts

| Concept | Problem it solves | Trade-off assumed |
|---|---|---|
| **CQRS** | Read and write workloads have different SLAs; coupling them causes contention. | Eventual consistency between Command and Query DBs. |
| **Redis Streams + Consumer Groups** | Durable, ordered event bus with replay and at-least-once delivery. | An extra infrastructure component to operate. |
| **Watermarking** | Projection worker resumes after a crash without missing or duplicating events. | Polling latency (5s default) instead of push-based notifications. |
| **Idempotency (`ON CONFLICT`)** | Reprocessing the same stream event never creates duplicate commands. | Slightly more complex insert logic; depends on a unique constraint. |
| **Eventual Consistency** | Read models may lag behind writes by seconds. | Dashboard may show stale data for a few polling cycles. |
| **AI in the edge (OpenRouter)** | Natural-language anomaly insights without blocking the data pipeline. | If OpenRouter is unreachable, `anomaly_insight` is `NULL` and the pipeline continues. |

---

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

---

## Nivel 3 — Multi-agente, DLQ, Auto-remediación y Observabilidad de Operaciones

`v3.0.0` transforma el pipeline CQRS en una arquitectura multi-agente con enrutamiento dinámico, dead letter queue y auto-remediación autónoma.

### Servicios de Agente (Nivel 3)

| Servicio | Responsabilidad | Stream Entrada | Stream Salida |
|---|---|---|---|
| **agent-router** | Valida esquema, decide local (Ollama) vs cloud (OpenRouter) vía CB | `transactions:raw` | `transactions:enrichment` |
| **agent-analyst** | Ejecuta LLM (Ollama local u OpenRouter cloud), aplica CB de IA | `transactions:enrichment` | `transactions:action` |
| **agent-action** | Persiste idempotentemente en Command DB (`ON CONFLICT`) | `transactions:action` | (PostgreSQL) |
| **agent-remediator** | Repara mensajes envenenados de la DLQ con fallback heurístico | `transactions:dlq` | `transactions:raw` / `transactions:dlq-final` |

### Circuit Breaker dedicado a IA (`cb:state:openrouter`)

El enrutador de IA tiene su propio Circuit Breaker con estados CLOSED/OPEN/HALF_OPEN almacenados en Redis. Cuando OpenRouter falla, el CB se abre y las transacciones complejas se desvían automáticamente a Ollama local. Fast-fail inmediato sin llamada de red.

### Dead Letter Queue (DLQ) y Auto-remediación

Los mensajes que fallan 3 veces se aíslan en `transactions:dlq`. El `agent-remediator` intenta repararlos usando OpenRouter con un prompt de reparación. Si tiene éxito, reinyecta en `transactions:raw` con `x-remediated=true`. Si agota los intentos (2), publica en `transactions:dlq-final` para alerta humana.

### Métricas y Heartbeats (Observabilidad de Operaciones)

Cada agente publica métricas atómicas en Redis:
- `metrics:routing:cloud` / `metrics:routing:local` — tráfico por destino
- `metrics:remediation:success` / `metrics:remediation:failed` — auto-remediación
- `agent:heartbeat:router|analyst|action|remediator` — salud del agente (TTL 30s)

El dashboard Streamlit muestra una pestaña "📊 Operaciones Nivel 3" con 4 paneles: estado de agentes, enrutamiento dinámico, auto-remediación y salud de colas.

### Tests E2E Nivel 3 (4 tests, todos ✅)

| Test | Qué verifica |
|---|---|
| `test_e2e_level3.py` | Routing dinámico: local (Ollama) vs cloud (OpenRouter), CB se abre tras fallos |
| `test_e2e_level3_step2.py` | DLQ: reintentos, poison pill aislado en DLQ |
| `test_e2e_level3_step3.py` | Self-healing: remediator cura mensajes envenenados |
| `test_dashboard_level3.py` | Dashboard: métricas, heartbeats, DLQ, remediación |

---



### Diagramas de arquitectura (Nivel 3)

![Arquitectura y Stack Tecnológico Principal v3](Arquitectura_y_stack_tecnológico_principalv3.png)

![Blueprint Arquitectónico LogiSense v3](Blueprint_Arquitectónico_LogiSense_-_Slide_1v3.png)



### Diagramas de arquitectura (Nivel 4)

![Arquitectura LogiSense v4](Arquitectura_LogiSense_-_Slide_1V4.png)

![Arquitectura y Stack Tecnológico v4](Arquitectura_y_stack_tecnológicoV4.png)

### Diagramas de arquitectura (Nivel 5)

![Arquitectura Técnica LogiSense v5](Arquitectura_Técnica_de_LogiSense_-_Slide_1V5.png)

![Infraestructura y Stack Tecnológico v5](Infraestructura_y_stack_tecnológicoV5.png)

![Arquitectura CQRS y Multi-agente v5](Arquitectura_CQRS_y_multi-agenteV5.png)

## Roadmap actualizado

- **Nivel 1** ✅ — CQRS base publicado (`v1.0.0`)
- **Nivel 2** ✅ — Circuit Breaker + Observabilidad + Resiliencia (`v2.0.0`)
- **Nivel 3** ✅ — Multi-agent dynamic routing + DLQ + Self-healing + Observabilidad (`v3.0.0`)
- **Nivel 4** ✅ — MLOps, observabilidad (OpenTelemetry, tracing, Prometheus, Grafana, Jaeger) + alerting (`v4.0.0`)
- **Nivel 5** ✅ — LLM-as-a-Judge evaluator, K3s + KEDA auto-scaling, Edge Node store-and-forward (`v5.0.0`)


## Nivel 4 — Observabilidad MLOps: OpenTelemetry + Prometheus + Grafana

`v4.0.0` añade observabilidad de nivel producción al pipeline multi-agente: trazabilidad distribuida end-to-end, métricas de GenAI (tokens, costo, latencia) y dashboard de operaciones MLOps.

### Trazabilidad Distribuida (OpenTelemetry)

Cada servicio instrumenta sus llamadas con OpenTelemetry: traces propagados mediante `traceparent` en cada evento de Redis Streams, spans semánticos (`ingest.publish`, `router.process`, `analyst.process`, `remediator.process`, `action.process`) y logs estructurados JSON con `trace_id`/`span_id` correlacionados.

| Componente | Tecnología | Puerto |
|---|---|---|
| **OpenTelemetry Collector** | `otel/opentelemetry-collector-contrib` | 4317 (OTLP gRPC) |
| **Jaeger** | `jaegertracing/all-in-one` | 16686 (UI de traces) |

Cada agente inicializa `TracerProvider` + `MeterProvider`, exporta por OTLP al collector, y inyecta el contexto de traza en cada `xadd` de Redis Streams. Un `trace_id` único recorre todo el flujo: ingest → router → analyst → action → (opcional) remediator.

### Métricas GenAI + Prometheus

Cada agente expone contadores OTel convertidos a Prometheus:
- `logisense_llm_tokens_total` — tokens de entrada/salida por modelo
- `logisense_llm_cost_usd` — costo estimado en USD por llamada LLM
- `logisense_remediation_success_total` / `logisense_remediation_failed_total` — auto-remediación

Prometheus hace scrape al OTel Collector cada 5s y expone las métricas en el puerto 9090.

### Dashboard Grafana de MLOps

Grafana (puerto 3001) con el dashboard `logisense-ops` y 4 paneles:
1. **Costo Total Estimado (USD)** — `sum(logisense_llm_cost_usd)`
2. **Tokens por Minuto por Modelo** — `sum(rate(logisense_llm_tokens_total[1m])) by (model)`
3. **Tasa de Éxito de Remediación** — contadores de éxito vs fallo
4. **Trazas Jaeger** — enlace dinámico a `http://localhost:16686`

Datosources provisionados: Prometheus (http://prometheus:9090) y Jaeger (http://jaeger:16686).

### Tests E2E Nivel 4 (todos ✅)

| Test | Qué verifica |
|---|---|
| `test_e2e_level3.py` | Trazabilidad distribuida: 12 transacciones, 6 spans encadenados, Jaeger API |
| `test_e2e_level3_step2.py` | Métricas GenAI: tokens, costo, span gen_ai.client con finish_reason |
| `test_dashboard_level3.py` | Dashboard Grafana: 4 paneles, 4/4 heartbeats, DLQ/DLQ-Final |

---

## Nivel 5 — LLM-as-a-Judge, K3s/KEDA Auto-scaling, Edge Node

`v5.0.0` lleva LogiSense a producción edge y gobernanza de IA: evaluación automática de respuestas LLM, orquestación en clúster K3s con auto-scaling KEDA, y nodos edge con store-and-forward 100% offline.

### LLM-as-a-Judge (Agente Evaluador Asíncrono)

Un agente dedicado (`agent-evaluator`) audita la calidad de las respuestas del `agent-analyst` sin afectar la latencia del flujo principal. Cada respuesta se puntúa del 1 al 5 con razonamiento y corrección sugerida, persistida en PostgreSQL (`llm_evaluations`) con trazabilidad completa vía OpenTelemetry.

| Característica | Implementación |
|---|---|
| **Juez local** | Ollama llama3:8b (costo cero de auditoría) |
| **Desacoplado** | Fire-and-forget vía `transactions:eval` (no afecta latencia) |
| **Salida validada** | Pydantic `EvaluationOutput` (score 1-5, razonamiento, corrección) |
| **Trazabilidad** | `trace_id` propaga desde ingesta hasta `llm_evaluations` |
| **Auto-remediación** | Fallo del juez → reintento/DLQ, nunca mensaje atascado |

### K3s + KEDA Auto-scaling (Plataforma)

Migración de Docker Compose a clúster K3s con auto-scaling basado en eventos de Redis Streams mediante KEDA:

| Componente | Tecnología | Propósito |
|---|---|---|
| **K3s** | Clúster Kubernetes ligero | Orquestación de contenedores |
| **KEDA** | Auto-scaling basado en eventos | Scale pods por `pendingEntries` del Consumer Group |
| **KEDA ScaledObject** | `redis-streams` trigger | `pendingEntriesThreshold="5"`, min 1, max 5 |
| **Graceful shutdown** | SIGINT/SIGTERM + XACK antes de salir | No perder mensajes en reinicios |
| **Pre-stop hook** | `sleep 5` + `terminationGracePeriodSeconds: 30` | Cierre ordenado de contenedores |

### Edge Node Store-and-Forward (100% Offline)

Nodo edge (`edge-api`) que opera sin dependencias externas, cola local en SQLite WAL y sincronización asíncrona con el centro:

| Característica | Implementación |
|---|---|
| **Base de datos local** | SQLite WAL, tabla `queue_local` |
| **Endpoint** | `POST /ingest` → 202 Accepted, encola localmente |
| **Sincronización** | `SyncTask` cada 10s, batch de 10, backoff exponencial |
| **source_node_id** | Propaga end-to-end hasta PostgreSQL |
| **Idempotencia** | Edge: `ON CONFLICT DO UPDATE`; Centro: `ON CONFLICT DO NOTHING` |
| **Cero dependencias externas** | Solo SQLite + FastAPI + httpx |

### Tests E2E Nivel 5 (todos ✅)

| Test | Qué verifica |
|---|---|
| `test_level5_step1.py` | LLM-as-a-Judge: normal score>=4, envenenada score<=2, trace_id válido |
| `test_keda_scaling.py` | KEDA: burst 50 transacciones, scale-up/scale-down, XPENDING=0 |
| `test_graceful_shutdown.py` | 5 mensajes, docker stop -t 30, 5/5 filas en PG y llm_evaluations |
| `test_edge_deployment.py` | Centro caído → 10 pending; restaurado → 10 synced / 0 pending |

---
---

## Tech Stack

| Layer | Technology | Purpose |
|---|---|---|
| **Ingestion** | FastAPI, Pydantic | HTTP API that validates and publishes POS transactions. |
| **Streaming** | Redis Streams + Consumer Groups | Durable event bus with replay and group-based consumption. |
| **Persistence (Write)** | PostgreSQL 15 (`logisense_cmd`) | Command database; source of truth for domain state. |
| **Persistence (Read)** | PostgreSQL 15 (`logisense_qry`) | Query database; denormalized aggregates for dashboards. |
| **AI / LLM** | OpenRouter (`qwen-2.5-72b-instruct`) | Optional anomaly insights; deterministic rule is the source of truth. |
| **Visualization** | Streamlit, Metabase | Read-only operational dashboard and BI exploration. |
| **Orchestration** | Docker Compose (15+ services) | Local development and single-node deployment. |
| **Edge / Platform** | SQLite WAL, FastAPI, httpx | Edge node store-and-forward, cero dependencias externas. |
| **Cluster / Autoscaling** | K3s, KEDA, kubectl, helm | Clúster ligero, auto-scaling por pending entries de Redis Streams. |
| **Observability** | OpenTelemetry, Jaeger, Prometheus, Grafana | Distributed tracing, GenAI metrics, MLOps dashboard. |

---

## Getting Started

```bash
# 1. Copy environment template
cp .env.example .env
# Windows: Copy-Item .env.example .env

# 2. Start all services
docker compose up -d --build

# 3. Apply SQL initialization (order matters)
#    The docker-entrypoint-initdb.d mounts handle this automatically on first start.
#    For manual application:
#      psql -h localhost -p 5434 -U logisense -d logisense_cmd -f scripts/init_cmd_db.sql
#      psql -h localhost -p 5434 -U logisense -d logisense_cmd -f scripts/alter_cmd_db.sql
#      psql -h localhost -p 5433 -U logisense -d logisense_qry -f scripts/init_qry_db.sql

# 4. Run end-to-end validation
docker compose run --rm validation
```

> **Port note:** If you have a local PostgreSQL on port 5432, set `CMD_DB_HOST_PORT=5434` in `.env` (or stop the local PG). The internal container port remains 5432.

---

## Project Structure

```
logisense/
├── .dockerignore
├── .env.example
├── .gitignore
├── LICENSE
├── README.md
├── bootstrap.ps1
├── bootstrap.sh
├── docker-compose.yml
├── requirements-dev.txt
├── docs/
│   ├── adr/
│   │   ├── ADR-001-cqrs.md
│   │   ├── ADR-002-redis-streams.md
│   │   ├── ADR-003-watermarking.md
│   │   ├── ADR-004-idempotency.md
│   │   └── ADR-005-deterministic-ai.md
│   └── wiki/
│       ├── Home.md
│       ├── Architecture.md
│       ├── CQRS-Pattern.md
│       ├── Event-Streaming.md
│       ├── Data-Resilience.md
│       ├── AI-Integration.md
│       ├── Operations.md
│       ├── Roadmap.md
│       ├── Nivel-2.md
│       ├── Circuit-Breaker.md
│       ├── Observability.md
│       └── Resilience-Center.md
├── scripts/
│   ├── Dockerfile.validation
│   ├── alter_cmd_db.sql
│   ├── init_cmd_db.sql
│   ├── init_db.sql
│   ├── init_qry_db.sql
│   ├── test_circuit_breaker_e2e.py
│   ├── test_distributed_cb_e2e.py
│   ├── test_dashboard_level3.py
│   ├── test_e2e_level3.py
│   ├── test_e2e_level3_step2.py
│   ├── test_e2e_level3_step3.py
│   ├── test_frontend_observability_e2e.py
│   ├── test_level5_step1.py
│   ├── test_edge_deployment.py
│   ├── test_graceful_shutdown.py
│   ├── test_keda_scaling.py
│   ├── test_observability_e2e.py
│   └── validate_e2e.py
├── services/
│   ├── ingest/
    │   ├── .dockerignore
    │   ├── Dockerfile
    │   ├── main.py
    │   └── requirements.txt
    ├── workers/
    │   ├── .dockerignore
    │   ├── circuit_breaker.py
    │   ├── Dockerfile
    │   ├── main.py
    │   └── requirements.txt
    ├── projection/
    │   ├── .dockerignore
    │   ├── Dockerfile
    │   ├── main.py
    │   └── requirements.txt
    ├── dashboard/
    │   ├── .dockerignore
    │   ├── Dockerfile
    │   ├── app.py
    │   ├── requirements.txt
    │   └── .streamlit/
    │       └── config.toml
    ├── agent-router/
    │   ├── .dockerignore
    │   ├── Dockerfile
    │   ├── agent-router.py
    │   └── requirements.txt
    ├── agent-analyst/
    │   ├── .dockerignore
    │   ├── Dockerfile
    │   ├── agent-analyst.py
    │   └── requirements.txt
    ├── agent-action/
    │   ├── .dockerignore
    │   ├── Dockerfile
    │   ├── agent-action.py
    │   └── requirements.txt
    ├── agent-router/
    │   ├── .dockerignore
    │   ├── Dockerfile
    │   ├── agent-router.py
    │   ├── requirements.txt
    │   └── telemetry.py
    ├── agent-analyst/
        │   ├── .dockerignore
        │   ├── Dockerfile
        │   ├── agent-analyst.py
        │   ├── requirements.txt
        │   └── telemetry.py
    ├── agent-action/
        │   ├── .dockerignore
        │   ├── Dockerfile
        │   ├── agent-action.py
        │   ├── requirements.txt
        │   └── telemetry.py
    ├── agent-remediator/
        │   ├── .dockerignore
        │   ├── Dockerfile
        │   ├── agent-remediator.py
        │   ├── requirements.txt
        │   └── telemetry.py
    ├── agent-evaluator/
        │   ├── .dockerignore
        │   ├── Dockerfile
        │   ├── agent-evaluator.py
        │   ├── requirements.txt
        │   └── telemetry.py
    └── edge-api/
        ├── .dockerignore
        ├── Dockerfile
        ├── db.py
        ├── main.py
        ├── requirements.txt
        └── sync.py
```

---

## License

MIT © 2026 AAbeijon1. See [`LICENSE`](./LICENSE) for details.
