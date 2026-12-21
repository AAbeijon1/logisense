# Home — LogiSense Wiki

Welcome to the LogiSense wiki. LogiSense is an event-driven CQRS system for autonomous retail replenishment with real-time anomaly detection.

## System overview

LogiSense ingests POS transactions through a FastAPI API, publishes them to Redis Streams, persists them to a Command database with AI-powered anomaly detection, then projects them to a Query database for read-optimized consumption via Streamlit and Metabase.

## Wiki navigation

| Page | Description |
|---|---|
| [Architecture](Architecture.md) | Deep dive into the data flow, Write/Read side separation, and the Mermaid diagram. |
| [CQRS Pattern](CQRS-Pattern.md) | Why CQRS was chosen, how it maps to two PostgreSQL databases, and what is sacrificed (eventual consistency). |
| [Event Streaming](Event-Streaming.md) | Redis Streams vs alternatives, Consumer Groups, XACK, PEL, replay semantics. |
| [Data Resilience](Data-Resilience.md) | Watermarking, idempotency, exactly-once vs at-least-once, failure matrix. |
| [AI Integration](AI-Integration.md) | How OpenRouter generates anomaly insights, the deterministic rule, and the NULL fallback. |
| [Operations](Operations.md) | Runbook: how to start, run E2E validation, and troubleshoot common issues. |
| [Roadmap](Roadmap.md) | Evolution plan from Nivel 2 to Nivel 5. |

## Quick links

- **Repository**: https://github.com/AAbeijon1/logisense
- **README**: https://github.com/AAbeijon1/logisense#readme
- **License**: MIT © 2026 AAbeijon1
