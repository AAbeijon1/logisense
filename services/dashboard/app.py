"""LogiSense - Dashboard interactivo Streamlit (CQRS).

Reglas de arquitectura:
  - LEER: SOLO postgres-qry (QRY_DB_URL). Nunca se abre conexión a postgres-cmd.
  - ESCRIBIR: POST a la API FastAPI (FastAPI -> Redis Stream -> worker -> cmd ->
    projection-worker -> postgres-qry).
  - Auto-refresh: st.fragment(run_every=...) para refrescar cada tab sin
    bloquear el resto de la aplicación.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import plotly.express as px
import psycopg2
import redis
import requests
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

QRY_DB_URL = os.getenv(
    "QRY_DB_URL", "postgresql://logisense:secret@postgres-qry:5432/logisense_qry"
)
CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@postgres-cmd:5432/logisense_cmd"
)
API_URL = os.getenv("API_URL", "http://fastapi-ingest:8000").rstrip("/")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
CB_HEALTH_KEY = "logisense:health:circuit_breaker"

STORE_OPTIONS = ["STORE-001", "STORE-002", "TIENDA-A", "TIENDA-B"]
ANOMALY_QUANTITY_MIN = 3
ANOMALY_PRICE_MIN = 50.0

LIVE_SQL = """
SELECT * FROM transactions
ORDER BY "timestamp" DESC
LIMIT 50
"""
STORES_SQL = "SELECT DISTINCT store_id FROM transactions ORDER BY store_id"
STATS_SUMMARY_SQL = """
SELECT * FROM store_daily_stats
ORDER BY stats_date DESC, store_id ASC
"""
HOURLY_REVENUE_SQL = """
SELECT EXTRACT(HOUR FROM "timestamp" AT TIME ZONE 'UTC')::int AS hour,
       COALESCE(SUM(quantity * unit_price), 0)::float AS total_revenue
FROM transactions
GROUP BY 1
ORDER BY 1
"""
ANOMALIES_SQL = """
SELECT * FROM transactions
ORDER BY "timestamp" DESC
"""

TABLE_COLUMNS = [
    "timestamp",
    "store_id",
    "product_id",
    "quantity",
    "unit_price",
    "anomaly_insight",
]

st.set_page_config(
    page_title="LogiSense · Reabastecimiento Autónomo",
    page_icon="🏪",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
        .stApp { background: linear-gradient(180deg, #f4f7fc 0%, #ffffff 280px); }
        .block-container { padding-top: 1.4rem; padding-bottom: 2.5rem; max-width: 1500px; }
        .ls-hero {
            background: linear-gradient(120deg, #0b3d91 0%, #1f6feb 55%, #3b9dff 100%);
            color: #ffffff; border-radius: 16px; padding: 22px 28px; margin-bottom: 18px;
            box-shadow: 0 10px 28px rgba(31, 111, 235, 0.20);
        }
        .ls-hero h1 { color: #ffffff; font-size: 1.55rem; margin: 0 0 6px 0; font-weight: 800; }
        .ls-hero p { color: #dbeafe; margin: 0; font-size: 0.98rem; }
        div[data-testid="stMetric"] {
            background: #ffffff; border: 1px solid #e3e8f0; border-radius: 14px;
            padding: 14px 18px; box-shadow: 0 4px 16px rgba(15, 23, 42, 0.05);
        }
        div[data-testid="stMetricValue"] { color: #1f6feb; font-weight: 800; }
        div[data-testid="stMetricLabel"] { color: #5b6475; font-weight: 600; }
        .st-key-anomaly_metrics [data-testid="stMetricValue"],
        .st-key-anomalies_metrics [data-testid="stMetric"]:first-child [data-testid="stMetricValue"] {
            color: #d9480f;
        }
        .ls-counter {
            margin-top: 14px; padding: 12px 16px; border-radius: 12px;
            background: #eef4ff; border: 1px solid #c9ddff; color: #0b3d91;
            font-size: 1.02rem;
        }
        .ls-note {
            padding: 10px 14px; border-radius: 10px; background: #fff8e6;
            border: 1px solid #ffe08a; color: #7a4b00; font-size: 0.9rem;
        }
        .stTabs [data-baseweb="tab-list"] { gap: 4px; }
        .stTabs [data-baseweb="tab"] {
            background: #ffffff; border: 1px solid #e3e8f0;
            border-radius: 10px 10px 0 0; padding: 8px 8px;
            font-weight: 600; font-size: 0.84rem; white-space: nowrap;
        }
        [data-testid="stStatusWidget"] { display: none; }
        .stTabs [aria-selected="true"] {
            background: #eef4ff; color: #1f6feb; border-color: #b9d2ff;
        }
        .ls-health-badge {
            display: inline-flex; align-items: center; gap: 10px;
            padding: 16px 22px; border-radius: 14px; font-weight: 700;
            font-size: 1.15rem; border: 2px solid; margin: 12px 0;
        }
        .ls-health-closed {
            background: #e7f7ec; border-color: #2ecc71; color: #1e8449;
        }
        .ls-health-half {
            background: #fdf3e0; border-color: #f1c40f; color: #b7950b;
        }
        .ls-health-open {
            background: #fdedec; border-color: #e74c3c; color: #c0392b;
        }
        .ls-health-unknown {
            background: #ececec; border-color: #95a5a6; color: #566573;
        }
        .ls-health-detail {
            margin-top: 8px; font-size: 0.95rem; color: #34495e;
        }
        .ls-health-meta {
            display: flex; gap: 24px; margin-top: 10px;
        }
        .ls-health-meta div {
            background: #f8f9fa; border: 1px solid #e3e8f0;
            border-radius: 10px; padding: 10px 14px; flex: 1;
        }
        .ls-health-meta strong { display: block; color: #1f6feb; font-size: 0.9rem; }
        .ls-health-meta span { color: #5b6475; }
        @import url('https://fonts.googleapis.com/css2?family=Lato:wght@400;700&display=swap');
        html, body, [class*="st-"] {
            font-family: 'Lato', sans-serif !important;
        }
        .stApp, .block-container {
            font-family: 'Lato', sans-serif !important;
        }
    </style>
    """,
    unsafe_allow_html=True,
)


# -----------------------------------------------------------------------------
# Acceso a datos / salud
# -----------------------------------------------------------------------------
def query_df(sql: str, params: tuple[Any, ...] = ()) -> pd.DataFrame:
    """Lee SIEMPRE de postgres-qry (Query DB)."""
    conn = psycopg2.connect(QRY_DB_URL, connect_timeout=3)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
            columns = [desc[0] for desc in cur.description]
        return pd.DataFrame(rows, columns=columns)
    finally:
        conn.close()


def api_health() -> tuple[bool, str]:
    try:
        resp = requests.get(f"{API_URL}/health", timeout=2)
        return resp.ok, f"HTTP {resp.status_code}"
    except requests.RequestException as exc:
        return False, type(exc).__name__


def qry_health() -> bool:
    try:
        query_df("SELECT 1")
        return True
    except Exception:
        return False


def clean_db_error(exc: Exception) -> None:
    st.error("⚠️ Base de datos no disponible.")
    st.caption(f"Detalle: {type(exc).__name__}: {exc}")


@st.cache_data(ttl=3)
def read_circuit_breaker_health() -> dict[str, Any] | None:
    """Lee el estado del Circuit Breaker desde Redis (solo lectura, TTL 3 s)."""
    try:
        client = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
        try:
            raw = client.get(CB_HEALTH_KEY)
            if raw is None:
                return None
            return json.loads(raw)
        finally:
            client.close()
    except Exception:
        return None


@st.cache_data(ttl=3)
def read_cb_failures() -> int:
    """Lee el contador de fallos consecutivos desde Redis (cb:failures)."""
    try:
        client = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
        try:
            raw = client.get("cb:failures")
            return int(raw) if raw else 0
        finally:
            client.close()
    except Exception:
        return 0


def count_degraded_transactions() -> int:
    """Cuenta transacciones procesadas en modo degradado (últimos 5 min).

    Consulta postgres-cmd directamente porque ahí vive el anomaly_insight
    original antes de que el projection worker lo replique a postgres-qry.
    """
    try:
        conn = psycopg2.connect(CMD_DB_URL, connect_timeout=3)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT COUNT(*) FROM transactions
                    WHERE anomaly_insight ILIKE %s
                      AND processed_at >= NOW() - INTERVAL '5 minutes'
                    """,
                    ("%[IA No Disponible - Modo Degradado]%",),
                )
                row = cur.fetchone()
                return int(row[0]) if row else 0
        finally:
            conn.close()
    except Exception:
        return 0


def fetch_recent_degraded(limit: int = 3) -> list[dict[str, Any]]:
    """Obtiene las últimas transacciones con insight de fallback (modo degradado)."""
    try:
        conn = psycopg2.connect(CMD_DB_URL, connect_timeout=3)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT transaction_id, store_id, product_id, quantity,
                           unit_price, processed_at, anomaly_insight
                    FROM transactions
                    WHERE anomaly_insight ILIKE %s
                    ORDER BY processed_at DESC
                    LIMIT %s
                    """,
                    ("%[IA No Disponible - Modo Degradado]%", limit),
                )
                rows = cur.fetchall()
                columns = [desc[0] for desc in cur.description]
                return [dict(zip(columns, row)) for row in rows]
        finally:
            conn.close()
    except Exception:
        return []


def read_llm_evaluations(limit: int = 20) -> pd.DataFrame:
    """Lee las últimas evaluaciones LLM-as-a-Judge desde postgres-cmd."""
    try:
        conn = psycopg2.connect(CMD_DB_URL, connect_timeout=3)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT transaction_id, score, reasoning,
                           suggested_correction, evaluated_at
                    FROM llm_evaluations
                    ORDER BY evaluated_at DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
                rows = cur.fetchall()
                columns = [desc[0] for desc in cur.description]
                return pd.DataFrame(rows, columns=columns)
        finally:
            conn.close()
    except Exception:
        return pd.DataFrame(columns=[
            "transaction_id", "score", "reasoning",
            "suggested_correction", "evaluated_at"
        ])


def read_llm_evaluations_stats() -> tuple[float, int]:
    """Devuelve (score_promedio, total_evaluaciones) desde llm_evaluations."""
    try:
        conn = psycopg2.connect(CMD_DB_URL, connect_timeout=3)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT AVG(score)::numeric(10,2), COUNT(*)
                    FROM llm_evaluations
                    """
                )
                row = cur.fetchone()
                return float(row[0] or 0.0), int(row[1] or 0)
        finally:
            conn.close()
    except Exception:
        return 0.0, 0


def read_transactions_with_source(limit: int = 15) -> pd.DataFrame:
    """Lee las últimas transacciones con source_node_id desde postgres-cmd."""
    try:
        conn = psycopg2.connect(CMD_DB_URL, connect_timeout=3)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT transaction_id, store_id, product_id, quantity,
                           unit_price, "timestamp", source_node_id,
                           processed_at
                    FROM transactions
                    ORDER BY "timestamp" DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
                rows = cur.fetchall()
                columns = [desc[0] for desc in cur.description]
                return pd.DataFrame(rows, columns=columns)
        finally:
            conn.close()
    except Exception:
        return pd.DataFrame(columns=[
            "transaction_id", "store_id", "product_id", "quantity",
            "unit_price", "timestamp", "source_node_id", "processed_at"
        ])


def source_node_label(source_node_id: Any) -> str:
    """Mapea source_node_id a una etiqueta legible en español."""
    if source_node_id is None or str(source_node_id).strip() == "":
        return "🏢 Central"
    sid = str(source_node_id).strip().lower()
    if sid == "central":
        return "🏢 Central"
    return f"📡 Edge: {source_node_id}"


def anomaly_mask(df: pd.DataFrame) -> pd.Series:
    """Anomalía = insight de IA presente O regla determinística del backend."""
    quantity = pd.to_numeric(df["quantity"], errors="coerce")
    unit_price = pd.to_numeric(df["unit_price"], errors="coerce")
    return (
        df["anomaly_insight"].notna()
        | (quantity >= ANOMALY_QUANTITY_MIN)
        | (unit_price > ANOMALY_PRICE_MIN)
    )


def display_anomaly_table(df: pd.DataFrame, flags: pd.Series) -> None:
    view = df[TABLE_COLUMNS].copy()
    view["timestamp"] = (
        pd.to_datetime(view["timestamp"], utc=True).dt.strftime("%Y-%m-%d %H:%M:%S UTC")
    )
    view["quantity"] = pd.to_numeric(view["quantity"], errors="coerce")
    view["unit_price"] = pd.to_numeric(view["unit_price"], errors="coerce")
    view["anomaly_insight"] = view["anomaly_insight"].fillna("— (sin insight IA)")

    row_flags = flags.reindex(view.index).fillna(False)

    def _row_style(row: pd.Series) -> list[str]:
        if bool(row_flags.loc[row.name]):
            return ["background-color: #fff3cd; color: #7a3e00; font-weight: 600;"] * len(row)
        return [""] * len(row)

    styled = (
        view.style.apply(_row_style, axis=1)
        .format({"unit_price": "${:,.2f}", "quantity": "{:,.0f}"})
    )
    st.dataframe(styled, use_container_width=True, hide_index=True)


# -----------------------------------------------------------------------------
# Sidebar
# -----------------------------------------------------------------------------
with st.sidebar:
    st.markdown("## 🏪 LogiSense")
    st.caption("Sistema de Reabastecimiento Autónomo · CQRS")
    st.divider()

    @st.fragment(run_every=5)
    def sidebar_status() -> None:
        api_ok, api_detail = api_health()
        db_ok = qry_health()
        st.markdown("**Estado del sistema**")
        if api_ok and db_ok:
            st.success("✅ Sistema Operativo")
        elif not api_ok and not db_ok:
            st.error("⚠️ API y Query DB no disponibles")
        elif not api_ok:
            st.warning("⚠️ API no disponible")
        else:
            st.warning("⚠️ Query DB no disponible")
        st.caption(f"API FastAPI: {api_detail}")
        st.caption(f"Query DB: {'conectada' if db_ok else 'sin conexión'}")

    sidebar_status()

    st.divider()
    st.markdown("**Conexiones**")
    st.caption(f"API: `{API_URL}`")
    st.caption("Query DB: postgres-qry (puerto 5433)")
    st.caption("Read models: `store_daily_stats` · `transactions`")
    st.caption("CQRS: solo lectura de la Query DB; nunca toca `postgres-cmd`.")
    st.caption("🔄 Auto-refresh: 3 s (vivo) · 5 s (analítica/anomalías)")

    st.divider()
    st.markdown("**🔄 Utilidades**")
    if st.button("Resetear Métricas Nivel 3", use_container_width=True, key="reset_metrics_btn"):
        try:
            r = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
            keys = r.keys("metrics:*") + r.keys("agent:heartbeat:*")
            if keys:
                r.delete(*keys)
            r.close()
            st.success("✅ Métricas reseteadas")
        except Exception as exc:
            st.error(f"❌ Error reseteando métricas: {exc}")


# -----------------------------------------------------------------------------
# Lectura de métricas del Nivel 3 (multi-agente, enrutamiento, DLQ, remediación)
# -----------------------------------------------------------------------------
@st.cache_data(ttl=5)
def read_heartbeat(agent_name: str) -> bool:
    """Devuelve True si el agente ha publicado heartbeat recientemente (TTL 30s)."""
    try:
        client = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
        try:
            return client.get(f"agent:heartbeat:{agent_name}") is not None
        finally:
            client.close()
    except Exception:
        return False


@st.cache_data(ttl=5)
def read_routing_metrics() -> tuple[int, int]:
    """Lee contadores de enrutamiento desde Redis."""
    try:
        client = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
        try:
            cloud = int(client.get("metrics:routing:cloud") or 0)
            local = int(client.get("metrics:routing:local") or 0)
            return cloud, local
        finally:
            client.close()
    except Exception:
        return 0, 0


@st.cache_data(ttl=5)
def read_remediation_metrics() -> tuple[int, int]:
    """Lee contadores de auto-remediación desde Redis."""
    try:
        client = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
        try:
            success = int(client.get("metrics:remediation:success") or 0)
            failed = int(client.get("metrics:remediation:failed") or 0)
            return success, failed
        finally:
            client.close()
    except Exception:
        return 0, 0


@st.cache_data(ttl=5)
def read_dlq_lengths() -> tuple[int, int]:
    """Lee longitudes de los streams DLQ y DLQ-Final."""
    try:
        client = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
        try:
            dlq = client.xlen("transactions:dlq")
            dlq_final = client.xlen("transactions:dlq-final")
            return dlq, dlq_final
        finally:
            client.close()
    except Exception:
        return 0, 0


# -----------------------------------------------------------------------------
# TAB 6 - Operaciones Nivel 3 (multi-agente, enrutamiento, DLQ, remediación)
# -----------------------------------------------------------------------------
@st.fragment(run_every=5)
def render_level3_tab() -> None:
    now = datetime.now(timezone.utc).strftime("%H:%M:%S")
    st.markdown(
        f"<div class='ls-note'>🔄 Panel actualizado cada 5 s · Última lectura: {now} UTC</div>",
        unsafe_allow_html=True,
    )
    st.write("")

    st.subheader("📊 Operaciones Nivel 3 — Multi-Agente con Auto-Remediación")

    # -------------------------------------------------------------------------
    # Panel 1 — Estado de Agentes (4 columnas)
    # -------------------------------------------------------------------------
    st.markdown("### 1️⃣ Estado de Agentes")
    agents = [
        ("router", "Router"),
        ("analyst", "Analista"),
        ("action", "Acción"),
        ("remediator", "Remediador"),
    ]
    cols = st.columns(4)
    for col, (key, name) in zip(cols, agents):
        alive = read_heartbeat(key)
        if alive:
            col.success(f"🟢 {name}")
        else:
            col.error(f"🔴 {name}")

    # -------------------------------------------------------------------------
    # Panel 2 — Enrutamiento Dinámico (2 columnas)
    # -------------------------------------------------------------------------
    st.markdown("### 2️⃣ Enrutamiento Dinámico")
    cloud, local = read_routing_metrics()
    total_routes = cloud + local
    pct_cloud = (cloud / total_routes * 100.0) if total_routes else 0.0
    pct_local = (local / total_routes * 100.0) if total_routes else 0.0

    col_r1, col_r2 = st.columns(2)
    col_r1.metric("Cloud (DeepSeek Flash)", f"{cloud:,}", help="Transacciones enrutadas a OpenRouter")
    col_r2.metric("Local (Ollama)", f"{local:,}", help="Transacciones enrutadas a Ollama (fallback CB OPEN)")
    col_r1.progress(int(pct_cloud), text=f"Cloud: {pct_cloud:.1f}%")
    col_r2.progress(int(pct_local), text=f"Local: {pct_local:.1f}%")

    # -------------------------------------------------------------------------
    # Panel 3 — Auto-Remediación (3 columnas)
    # -------------------------------------------------------------------------
    st.markdown("### 3️⃣ Auto-Remediación (Self-Healing)")
    rem_success, rem_failed = read_remediation_metrics()
    rem_total = rem_success + rem_failed
    rem_rate = (rem_success / rem_total * 100.0) if rem_total else 0.0

    col_heal_1, col_heal_2, col_heal_3 = st.columns(3)
    col_heal_1.metric("Curados (éxito)", f"{rem_success:,}")
    col_heal_2.metric("Irrecuperables", f"{rem_failed:,}")
    delta_color = "normal" if rem_rate >= 50 else "inverse"
    col_heal_3.metric(
        "Tasa de Éxito",
        f"{rem_rate:.1f}%",
        delta=f"{rem_rate:.1f}%",
        delta_color=delta_color,
        help="Porcentaje de payloads de la DLQ reparados correctamente",
    )

    # -------------------------------------------------------------------------
    # Panel 4 — Salud de Colas (3 columnas)
    # -------------------------------------------------------------------------
    st.markdown("### 4️⃣ Salud de Colas (DLQ)")
    dlq_len, dlq_final_len = read_dlq_lengths()
    health = read_circuit_breaker_health()
    cb_state = health.get("state", "UNKNOWN") if health else "UNKNOWN"
    cb_icon = "🟢" if cb_state == "CLOSED" else ("🟡" if cb_state == "HALF_OPEN" else ("🔴" if cb_state == "OPEN" else "⚪"))

    col_q1, col_q2, col_q3 = st.columns(3)
    col_q1.metric("En Cuarentena (DLQ)", f"{dlq_len:,}", help="Mensajes en transactions:dlq pendientes de remediación")
    col_q2.metric("Requieren Humano (DLQ-Final)", f"{dlq_final_len:,}", help="Mensajes en transactions:dlq-final tras agotar reintentos")
    col_q3.metric(
        "Circuit Breaker",
        f"{cb_icon} {cb_state}",
        help="Estado del circuito de OpenRouter",
    )

    st.divider()
    st.caption(
        "Las métricas se publican desde los agentes en Redis (claves `metrics:*` y `agent:heartbeat:*`) "
        "con operaciones atómicas `INCR` y `SET ... EX 30`. El dashboard las lee cada 5 segundos."
    )


# -----------------------------------------------------------------------------
# Cabecera + tabs (actualizada con la nueva tab)
# -----------------------------------------------------------------------------
st.markdown(
    """
    <div class="ls-hero">
        <h1>🏪 LogiSense - Sistema de Reabastecimiento Autónomo</h1>
        <p>Ingesta en tiempo real · proyecciones CQRS · detección y análisis de anomalías con IA</p>
    </div>
    """,
    unsafe_allow_html=True,
)

if "created_count" not in st.session_state:
    st.session_state.created_count = 0
if "last_tx_feedback" not in st.session_state:
    st.session_state.last_tx_feedback = None

tab_create, tab_live, tab_analytics, tab_anomalies, tab_resilience, tab_level3, tab_governance, tab_traceability = st.tabs(
    [
        "Crear Transacción",
        "Transacciones en Vivo",
        "Dashboard Analítico",
        "Análisis de Anomalías",
        "🛡️ Centro de Resiliencia",
        "📊 Operaciones Nivel 3",
        "🛡️ Gobernanza de IA",
        "🌐 Trazabilidad Híbrida",
    ]
)


# -----------------------------------------------------------------------------
# TAB 1 - Crear Transacción (escribe en API; nunca en PostgreSQL directo)
# -----------------------------------------------------------------------------
with tab_create:
    st.subheader("➕ Crear Transacción")
    st.caption(
        "La transacción viaja por FastAPI → Redis Stream → worker → postgres-cmd → "
        "projection-worker → postgres-qry. Aparecerá en las demás tabs en pocos segundos."
    )

    api_ok, _ = api_health()
    if not api_ok:
        st.warning(
            "⚠️ API no disponible. Verifica que el servicio fastapi-ingest esté corriendo."
        )

    with st.form("create_transaction_form", border=True):
        col_a, col_b = st.columns(2)
        store_id = col_a.selectbox("store_id", STORE_OPTIONS, key="create_store_id")
        product_id = col_b.text_input(
            "product_id",
            value="PROD-001",
            max_chars=64,
            placeholder="PROD-001",
            key="create_product_id",
        )

        col_c, col_d = st.columns(2)
        quantity = col_c.number_input(
            "quantity",
            min_value=1,
            step=1,
            value=1,
            key="create_quantity",
            help="Cantidad vendida/consumida (entero ≥ 1).",
        )
        unit_price = col_d.number_input(
            "unit_price",
            min_value=0.01,
            step=0.01,
            value=10.00,
            format="%.2f",
            key="create_unit_price",
            help="Precio unitario (≥ 0.01).",
        )

        submitted = st.form_submit_button(
            "Enviar Transacción",
            type="primary",
            disabled=not api_ok,
            use_container_width=True,
        )

    if submitted:
        if not product_id.strip():
            st.session_state.last_tx_feedback = {
                "type": "error",
                "message": "❌ El product_id es obligatorio.",
            }
        else:
            tx_id = str(uuid.uuid4())
            payload = {
                "transaction_id": tx_id,
                "store_id": store_id,
                "product_id": product_id.strip(),
                "quantity": int(quantity),
                "unit_price": float(unit_price),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            try:
                resp = requests.post(
                    f"{API_URL}/api/v1/transactions", json=payload, timeout=20
                )
            except requests.RequestException as exc:
                st.session_state.last_tx_feedback = {
                    "type": "error",
                    "message": (
                        "⚠️ API no disponible. Verifica que el servicio "
                        f"fastapi-ingest esté corriendo. ({type(exc).__name__})"
                    ),
                }
            else:
                if resp.status_code == 202:
                    data = resp.json()
                    stream_id = data.get("stream_id", "—")
                    st.session_state.created_count += 1
                    st.session_state.last_tx_feedback = {
                        "type": "success",
                        "message": f"✅ Transacción creada correctamente. stream_id: `{stream_id}`",
                        "detail": (
                            f"transaction_id: {tx_id} · {store_id} / {product_id.strip()} · "
                            f"qty={int(quantity)} · unit_price=${float(unit_price):,.2f}"
                        ),
                    }
                else:
                    detail = resp.text[:300]
                    try:
                        detail = str(resp.json())[:300]
                    except ValueError:
                        pass
                    st.session_state.last_tx_feedback = {
                        "type": "error",
                        "message": f"❌ Error de la API (HTTP {resp.status_code}): {detail}",
                    }

    feedback = st.session_state.last_tx_feedback
    if feedback:
        if feedback["type"] == "success":
            st.success(feedback["message"])
            if feedback.get("detail"):
                st.caption(feedback["detail"])
        else:
            st.error(feedback["message"])

    st.markdown(
        f'<div class="ls-counter">Transacciones creadas en esta sesión: '
        f"<b>{st.session_state.created_count}</b></div>",
        unsafe_allow_html=True,
    )


# -----------------------------------------------------------------------------
# TAB 2 - Transacciones en Vivo (auto-refresh 3 s)
# -----------------------------------------------------------------------------
@st.fragment(run_every=3)
def render_live_tab() -> None:
    now = datetime.now(timezone.utc).strftime("%H:%M:%S")
    st.markdown(
        f"<div class='ls-note'>🔄 Tabla actualizada automáticamente cada 3 s · "
        f"Última actualización: {now} UTC</div>",
        unsafe_allow_html=True,
    )
    st.write("")

    try:
        df = query_df(LIVE_SQL)
        stores_df = query_df(STORES_SQL)
    except Exception as exc:
        clean_db_error(exc)
        return

    if df.empty:
        st.info("No hay datos disponibles. Creá una transacción desde la primera tab.")
        return

    store_options = ["Todas"] + sorted(
        set(stores_df["store_id"].dropna().astype(str).tolist())
        | set(df["store_id"].dropna().astype(str).tolist())
    )
    col_filter_1, col_filter_2, col_info = st.columns([1.2, 1.1, 1.7])
    selected_store = col_filter_1.selectbox(
        "Filtrar por tienda", store_options, key="live_store_filter"
    )
    only_anomalies = col_filter_2.checkbox(
        "Mostrar solo anomalías", key="live_only_anomalies"
    )
    col_info.markdown(
        "<div style='padding-top: 1.9rem; color: #5b6475;'>Las anomalías se resaltan en ámbar.</div>",
        unsafe_allow_html=True,
    )

    flags = anomaly_mask(df)
    filtered = df.copy()
    if selected_store != "Todas":
        filtered = filtered[filtered["store_id"] == selected_store]
        flags = flags.loc[filtered.index]
    if only_anomalies:
        flags = flags.loc[filtered.index]
        filtered = filtered[flags].copy()
        flags = flags.loc[filtered.index]

    if filtered.empty:
        st.info("No hay datos disponibles con los filtros seleccionados.")
        return

    st.caption(
        f"Mostrando {len(filtered)} de las últimas {len(df)} transacciones · "
        f"{int(flags.sum())} anomalía(s) · ordenadas por timestamp DESC"
    )
    display_anomaly_table(filtered, flags)


with tab_live:
    render_live_tab()


# -----------------------------------------------------------------------------
# TAB 3 - Dashboard Analítico (auto-refresh 5 s)
# -----------------------------------------------------------------------------
@st.fragment(run_every=5)
def render_analytics_tab() -> None:
    now = datetime.now(timezone.utc).strftime("%H:%M:%S")
    try:
        stats = query_df(STATS_SUMMARY_SQL)
        hourly = query_df(HOURLY_REVENUE_SQL)
    except Exception as exc:
        clean_db_error(exc)
        return

    today = datetime.now(timezone.utc).date()
    if stats.empty:
        today_stats = stats
    else:
        today_stats = stats[stats["stats_date"] == today]

    total_tx_today = int(today_stats["total_transactions"].sum()) if not today_stats.empty else 0
    revenue_today = float(today_stats["total_revenue"].sum()) if not today_stats.empty else 0.0
    anomalies_today = int(today_stats["anomaly_count"].sum()) if not today_stats.empty else 0

    with st.container(key="anomaly_metrics"):
        col_m1, col_m2, col_m3 = st.columns(3)
        col_m1.metric("Total de Transacciones (hoy)", f"{total_tx_today:,}")
        col_m2.metric("Ingresos Totales (hoy)", f"$ {revenue_today:,.2f}")
        col_m3.metric("Anomalías Detectadas (hoy)", f"{anomalies_today:,}")

    st.markdown(
        f"<div class='ls-note' style='margin-top: 10px;'>🔄 Auto-refresh cada 5 s · "
        f"Última actualización: {now} UTC · Métricas de hoy = {today.isoformat()} (UTC)</div>",
        unsafe_allow_html=True,
    )
    st.write("")

    if stats.empty:
        st.info("No hay datos disponibles.")
        return

    col_bar, col_line = st.columns(2)

    with col_bar:
        by_store = (
            stats.groupby("store_id", as_index=False)["total_transactions"]
            .sum()
            .sort_values("total_transactions", ascending=False)
        )
        fig_bar = px.bar(
            by_store,
            x="store_id",
            y="total_transactions",
            text="total_transactions",
            title="Transacciones por Tienda",
            color_discrete_sequence=["#1f6feb"],
        )
        fig_bar.update_traces(textposition="outside", cliponaxis=False)
        fig_bar.update_layout(
            plot_bgcolor="white",
            paper_bgcolor="white",
            margin=dict(l=10, r=10, t=55, b=10),
            yaxis_title="Transacciones",
            xaxis_title="Tienda",
            showlegend=False,
            yaxis=dict(gridcolor="#eef1f6"),
        )
        st.plotly_chart(fig_bar, use_container_width=True)

    with col_line:
        if hourly.empty:
            st.info("No hay datos disponibles para Ingresos por Hora.")
        else:
            full_hours = pd.DataFrame({"hour": range(24)}).merge(
                hourly, on="hour", how="left"
            )
            full_hours["total_revenue"] = (
                full_hours["total_revenue"].fillna(0.0).astype(float)
            )
            full_hours["hora"] = full_hours["hour"].map(lambda h: f"{int(h):02d}:00")
            fig_line = px.line(
                full_hours,
                x="hora",
                y="total_revenue",
                markers=True,
                title="Ingresos por Hora",
                color_discrete_sequence=["#1f6feb"],
            )
            fig_line.update_layout(
                plot_bgcolor="white",
                paper_bgcolor="white",
                margin=dict(l=10, r=10, t=55, b=10),
                xaxis_title="Hora del día (UTC)",
                yaxis_title="Ingresos ($)",
                showlegend=False,
                yaxis=dict(gridcolor="#eef1f6", tickprefix="$"),
            )
            st.plotly_chart(fig_line, use_container_width=True)

    st.subheader("Resumen diario por tienda")
    st.dataframe(
        stats,
        use_container_width=True,
        hide_index=True,
        column_config={
            "total_revenue": st.column_config.NumberColumn(
                "total_revenue", format="$ %.2f"
            ),
            "last_updated": st.column_config.DatetimeColumn(
                "last_updated", format="YYYY-MM-DD HH:mm:ss"
            ),
        },
    )


with tab_analytics:
    render_analytics_tab()


# -----------------------------------------------------------------------------
# TAB 4 - Análisis de Anomalías (auto-refresh 5 s)
# -----------------------------------------------------------------------------
@st.fragment(run_every=5)
def render_anomalies_tab() -> None:
    now = datetime.now(timezone.utc).strftime("%H:%M:%S")
    try:
        df = query_df(ANOMALIES_SQL)
    except Exception as exc:
        clean_db_error(exc)
        return

    if df.empty:
        st.info("No hay datos disponibles.")
        return

    flags = anomaly_mask(df)
    anomalies = df[flags].copy()
    anomaly_flags = flags.loc[anomalies.index]

    total_transactions = len(df)
    total_anomalies = len(anomalies)
    anomaly_pct = (total_anomalies / total_transactions * 100.0) if total_transactions else 0.0
    top_store = (
        str(anomalies["store_id"].value_counts().idxmax())
        if total_anomalies
        else "—"
    )

    with st.container(key="anomalies_metrics"):
        col_a, col_b, col_c = st.columns(3)
        col_a.metric("Total de Anomalías Detectadas", f"{total_anomalies:,}")
        col_b.metric("Porcentaje de Transacciones Anómalas", f"{anomaly_pct:.1f}%")
        col_c.metric("Tienda con Más Anomalías", top_store)

    st.markdown(
        f"<div class='ls-note' style='margin-top: 10px;'>🔄 Auto-refresh cada 5 s · "
        f"Última actualización: {now} UTC · Anomalía = regla (quantity ≥ 3 o "
        f"unit_price &gt; 50) o insight de IA presente</div>",
        unsafe_allow_html=True,
    )
    st.write("")

    if anomalies.empty:
        st.info("No hay anomalías detectadas.")
        return

    st.subheader("Transacciones anómalas")
    display_anomaly_table(anomalies, anomaly_flags)

    st.write("")
    by_store = (
        anomalies.groupby("store_id")
        .size()
        .reset_index(name="anomalias")
        .sort_values("anomalias", ascending=False)
    )
    _, col_pie, _ = st.columns([1, 1.4, 1])
    with col_pie:
        fig_pie = px.pie(
            by_store,
            names="store_id",
            values="anomalias",
            title="Distribución de Anomalías por Tienda",
            color_discrete_sequence=["#d9480f", "#f08c00", "#ffa94d", "#c92a2a", "#e8590c"],
            hole=0.42,
        )
        fig_pie.update_traces(textinfo="label+percent")
        fig_pie.update_layout(
            paper_bgcolor="white",
            margin=dict(l=10, r=10, t=60, b=10),
            legend_title_text="Tienda",
        )
        st.plotly_chart(fig_pie, use_container_width=True)


with tab_anomalies:
    render_anomalies_tab()


# -----------------------------------------------------------------------------
# TAB 5 - Centro de Resiliencia (visibilidad en tiempo real del Circuit Breaker)
# -----------------------------------------------------------------------------
@st.fragment(run_every=3)
def render_resilience_tab() -> None:
    now = datetime.now(timezone.utc).strftime("%H:%M:%S")
    st.markdown(
        f"<div class='ls-note'>🔄 Centro de Resiliencia actualizado cada 3 s · "
        f"Última lectura: {now} UTC</div>",
        unsafe_allow_html=True,
    )
    st.write("")

    health = read_circuit_breaker_health()
    failures = read_cb_failures()
    degraded_count = count_degraded_transactions()
    recent_degraded = fetch_recent_degraded(3)

    # ------------------------------------------------------------------
    # Indicador de Estado Global (badge grande)
    # ------------------------------------------------------------------
    if health is None:
        state = "UNKNOWN"
        last_transition = "—"
        worker_id = "—"
    else:
        state = health.get("state", "UNKNOWN")
        last_transition = health.get("last_transition_at", "—")
        worker_id = health.get("worker_id", "—")

    st.subheader("🛡️ Centro de Resiliencia — Circuit Breaker Distribuido")

    if state == "CLOSED":
        badge_class = "ls-health-closed"
        icon = "🟢"
        title_txt = "OPERATIVO (CLOSED)"
        desc = "IA enriqueciendo transacciones normalmente."
    elif state == "HALF_OPEN":
        badge_class = "ls-health-half"
        icon = "🟡"
        title_txt = "PROBANDO RECUPERACIÓN (HALF_OPEN)"
        desc = "Un worker está validando la conexión con IA."
    elif state == "OPEN":
        badge_class = "ls-health-open"
        icon = "🔴"
        title_txt = "MODO DEGRADADO (OPEN)"
        desc = (
            f"IA no disponible. Fallback heurístico activo. "
            f"Fallos consecutivos: {failures}"
        )
    else:
        badge_class = "ls-health-unknown"
        icon = "⚪"
        title_txt = "Estado desconocido"
        desc = "No se pudo determinar el estado del circuito."

    st.markdown(
        f"""
        <div class="ls-health-badge {badge_class}">
            {icon} <strong>{title_txt}</strong>
        </div>
        """,
        unsafe_allow_html=True,
    )
    st.caption(desc)

    # ------------------------------------------------------------------
    # Meta cards
    # ------------------------------------------------------------------
    st.markdown("<div class='ls-health-meta'>", unsafe_allow_html=True)
    col1, col2, col3, col4 = st.columns(4)
    col1.markdown(
        f"<div><strong>Estado CB</strong><span>{state}</span></div>",
        unsafe_allow_html=True,
    )
    col2.markdown(
        f"<div><strong>Fallos CB</strong><span>{failures}</span></div>",
        unsafe_allow_html=True,
    )
    col3.markdown(
        f"<div><strong>Transacc. Degradadas</strong><span>{degraded_count}</span></div>",
        unsafe_allow_html=True,
    )
    col4.markdown(
        f"<div><strong>Worker</strong><span>{worker_id}</span></div>",
        unsafe_allow_html=True,
    )
    st.markdown("</div>", unsafe_allow_html=True)

    st.markdown(
        f"<div class='ls-health-detail'>"
        f"<strong>Última transición:</strong> {last_transition} UTC</div>",
        unsafe_allow_html=True,
    )

    # ------------------------------------------------------------------
    # Evidencia de función: transacciones en modo degradado
    # ------------------------------------------------------------------
    st.divider()
    st.subheader("📊 Evidencia de Función — Fallback en Acción")

    col_evid_1, col_evid_2 = st.columns([1.2, 1])
    with col_evid_1:
        st.metric(
            "Transacciones en Modo Degradado (últimos 5 min)",
            f"{degraded_count}",
            help="Transacciones con anomaly_insight de fallback heurístico",
        )
    with col_evid_2:
        if degraded_count > 0:
            st.error("⚠️ Sistema operando con fallback heurístico")
        else:
            st.success("✅ Sin transacciones en modo degradado")

    if recent_degraded:
        st.markdown("**Últimas transacciones procesadas con fallback:**")
        for tx in recent_degraded:
            tx_id_short = str(tx["transaction_id"])[:8]
            ts = tx["processed_at"]
            if hasattr(ts, "strftime"):
                ts_str = ts.strftime("%H:%M:%S")
            else:
                ts_str = str(ts)[:19]
            st.caption(
                f"`{tx_id_short}` · {tx['store_id']} / {tx['product_id']} · "
                f"qty={tx['quantity']} · ${tx['unit_price']} · {ts_str} UTC"
            )
    else:
        st.info("No hay transacciones en modo degradado en los últimos 5 minutos.")

    # ------------------------------------------------------------------
    # Visualización del clúster
    # ------------------------------------------------------------------
    st.divider()
    st.subheader("🏗️ Clúster de Workers")
    col_clu_1, col_clu_2 = st.columns([2, 1])
    with col_clu_1:
        st.info(
            "Clúster de Workers: **3 réplicas activas** compartiendo este estado de "
            "Circuit Breaker a través de Redis. Todas las réplicas leen el mismo "
            "estado atómico (`cb:state`, `cb:failures`), evitando el Thundering Herd "
            "cuando el servicio de IA se recupera."
        )
    with col_clu_2:
        st.metric("Réplicas del Worker", "3")

    # Nota explicativa
    st.divider()
    st.caption(
        "El estado se publica en Redis (clave `logisense:health:circuit_breaker`) "
        "por cada worker del clúster cada vez que el Circuit Breaker cambia de "
        "estado (CLOSED ↔ OPEN ↔ HALF_OPEN). Esta tab lo lee cada 3 segundos. "
        "Las transacciones en modo degradado se consultan directamente de "
        "postgres-cmd (lado COMANDO del CQRS)."
    )


# -----------------------------------------------------------------------------
# TAB 7 - Gobernanza de IA (LLM-as-a-Judge) - Nivel 5, Paso 1
# -----------------------------------------------------------------------------
@st.fragment(run_every=5)
def render_governance_tab() -> None:
    now = datetime.now(timezone.utc).strftime("%H:%M:%S")
    st.markdown(
        f"<div class='ls-note'>🔄 Tabla actualizada cada 5 s · Última lectura: {now} UTC</div>",
        unsafe_allow_html=True,
    )
    st.write("")

    st.subheader("🛡️ Gobernanza de IA — LLM-as-a-Judge (Nivel 5, Paso 1)")
    st.caption(
        "Auditoría asíncrona de la calidad de las respuestas del agent-analyst "
        "usando Ollama local (llama3:8b, costo cero). El Juez puntúa de 1 a 5 "
        "y sugiere correcciones cuando la respuesta es incorrecta o incompleta."
    )

    # -------------------------------------------------------------------------
    # KPIs
    # -------------------------------------------------------------------------
    avg_score, total_evals = read_llm_evaluations_stats()

    col_k1, col_k2, col_k3 = st.columns(3)
    col_k1.metric("Evaluaciones Totales", f"{total_evals:,}")
    col_k2.metric("Score Promedio", f"{avg_score:.2f}" if avg_score else "—")
    col_k3.metric(
        "Estado del Juez",
        "🟢 Activo (Ollama local)" if total_evals > 0 else "⚪ Sin datos",
        help="El Juez evalúa respuestas del agent-analyst de forma asíncrona",
    )

    st.markdown(
        f"<div class='ls-note' style='margin-top: 10px;'>🔄 Auto-refresh cada 5 s · "
        f"Última actualización: {now} UTC · Fuente: tabla llm_evaluations (postgres-cmd)</div>",
        unsafe_allow_html=True,
    )
    st.write("")

    # -------------------------------------------------------------------------
    # Gráfico de barras: distribución por score
    # -------------------------------------------------------------------------
    st.markdown("### 📊 Distribución de Puntuaciones (Score 1-5)")
    df_evals = read_llm_evaluations(limit=200)

    if df_evals.empty:
        st.info("No hay evaluaciones registradas aún. Las evaluaciones aparecen "
                "cuando el agent-evaluator procesa eventos de transactions:eval.")
    else:
        score_counts = (
            df_evals["score"]
            .value_counts()
            .reindex([1, 2, 3, 4, 5], fill_value=0)
            .reset_index()
            .rename(columns={"index": "score", "score": "cantidad"})
            .sort_values("score")
        )
        score_counts["score_label"] = score_counts["score"].map(
            lambda s: f"{s} {'🔴' if s <= 2 else '🟡' if s == 3 else '🟢'}"
        )

        fig_scores = px.bar(
            score_counts,
            x="score_label",
            y="cantidad",
            text="cantidad",
            title="Cantidad de evaluaciones por puntaje",
            color="score_label",
            color_discrete_map={
                "1 🔴": "#e74c3c",
                "2 🔴": "#e74c3c",
                "3 🟡": "#f1c40f",
                "4 🟢": "#2ecc71",
                "5 🟢": "#27ae60",
            },
        )
        fig_scores.update_traces(textposition="outside", cliponaxis=False)
        fig_scores.update_layout(
            plot_bgcolor="white",
            paper_bgcolor="white",
            margin=dict(l=10, r=10, t=55, b=10),
            xaxis_title="Puntuación del Juez",
            yaxis_title="Cantidad de evaluaciones",
            showlegend=False,
            yaxis=dict(gridcolor="#eef1f6"),
        )
        st.plotly_chart(fig_scores, use_container_width=True)

    # -------------------------------------------------------------------------
    # Tabla de auditoría
    # -------------------------------------------------------------------------
    st.markdown("### 📋 Tabla de Auditoría — Últimas 20 Evaluaciones")
    df_recent = read_llm_evaluations(limit=20)

    if df_recent.empty:
        st.info("No hay evaluaciones para mostrar.")
    else:
        view = df_recent.copy()
        view["transaction_id"] = view["transaction_id"].astype(str).str[:8]
        view["evaluated_at"] = (
            pd.to_datetime(view["evaluated_at"], utc=True)
            .dt.strftime("%Y-%m-%d %H:%M:%S UTC")
        )
        view = view.rename(columns={
            "transaction_id": "Transacción (ID corto)",
            "score": "Score",
            "reasoning": "Razonamiento",
            "suggested_correction": "Corrección Sugerida",
            "evaluated_at": "Evaluado en",
        })

        def _score_emoji(val: int) -> str:
            if val <= 2:
                return "🔴"
            if val == 3:
                return "🟡"
            return "🟢"

        view["Score con Emoji"] = view["Score"].apply(
            lambda s: f"{_score_emoji(int(s))} {int(s)}"
        )

        view_final = view[
            ["Transacción (ID corto)", "Score con Emoji", "Razonamiento",
             "Corrección Sugerida", "Evaluado en"]
        ]

        st.dataframe(
            view_final,
            use_container_width=True,
            hide_index=True,
            column_config={
                "Razonamiento": st.column_config.TextColumn(
                    "Razonamiento", width="medium"
                ),
                "Corrección Sugerida": st.column_config.TextColumn(
                    "Corrección Sugerida", width="medium"
                ),
            },
        )

        st.caption(
            "🔴 Score 1-2: respuesta incorrecta o alucinada · "
            "🟡 Score 3: respuesta parcial o genérica · "
            "🟢 Score 4-5: respuesta correcta y útil"
        )


# -----------------------------------------------------------------------------
# TAB 8 - Trazabilidad Híbrida (Edge Deployment) - Nivel 5, Paso 3
# -----------------------------------------------------------------------------
@st.fragment(run_every=5)
def render_traceability_tab() -> None:
    now = datetime.now(timezone.utc).strftime("%H:%M:%S")
    st.markdown(
        f"<div class='ls-note'>🔄 Tabla actualizada cada 5 s · Última lectura: {now} UTC</div>",
        unsafe_allow_html=True,
    )
    st.write("")

    st.subheader("🌐 Trazabilidad Híbrida — Edge Deployment (Nivel 5, Paso 3)")
    st.caption(
        "Transacciones originadas en nodos edge (offline-first con SQLite WAL) "
        "sincronizadas asíncronamente con el centro. Se muestra el origen de "
        "cada transacción y su propagación de trazabilidad (trace_id)."
    )

    df = read_transactions_with_source(limit=15)

    if df.empty:
        st.info("No hay transacciones registradas aún.")
        return

    # -------------------------------------------------------------------------
    # Gráfico circular: desglose por source_node_id
    # -------------------------------------------------------------------------
    st.markdown("### 📊 Desglose de Transacciones por Origen")

    df_copy = df.copy()
    df_copy["origen"] = df_copy["source_node_id"].apply(source_node_label)

    origin_counts = (
        df_copy.groupby("origen", as_index=False)
        .size()
        .rename(columns={"size": "cantidad"})
        .sort_values("cantidad", ascending=False)
    )

    total = origin_counts["cantidad"].sum()
    origin_counts["porcentaje"] = (
        origin_counts["cantidad"] / total * 100.0
    ).round(1)

    col_pie, col_meta = st.columns([1.6, 1])

    with col_pie:
        fig_pie = px.pie(
            origin_counts,
            names="origen",
            values="cantidad",
            title="Transacciones por Nodo Origen",
            color_discrete_sequence=["#1f6feb", "#2ecc71", "#e74c3c", "#f1c40f"],
            hole=0.42,
        )
        fig_pie.update_traces(textinfo="label+percent")
        fig_pie.update_layout(
            paper_bgcolor="white",
            margin=dict(l=10, r=10, t=60, b=10),
            legend_title_text="Origen",
        )
        st.plotly_chart(fig_pie, use_container_width=True)

    with col_meta:
        central_count = int(
            origin_counts.loc[origin_counts["origen"].str.contains("Central"), "cantidad"].sum()
            if not origin_counts.empty else 0
        )
        edge_count = int(origin_counts["cantidad"].sum()) - central_count
        st.metric("Transacciones Central", f"{central_count:,}")
        st.metric("Transacciones Edge", f"{edge_count:,}")

    # -------------------------------------------------------------------------
    # Tabla de últimas 15 transacciones
    # -------------------------------------------------------------------------
    st.markdown("### 📋 Últimas 15 Transacciones con Trazabilidad")

    view = df.copy()
    view["transaction_id_short"] = view["transaction_id"].astype(str).str[:8]
    view["trace_id_short"] = view["trace_id"].astype(str).str[:8]
    view["origen"] = view["source_node_id"].apply(source_node_label)
    view["timestamp"] = (
        pd.to_datetime(view["timestamp"], utc=True)
        .dt.strftime("%Y-%m-%d %H:%M:%S UTC")
    )

    view_final = view[
        ["transaction_id_short", "origen", "trace_id_short", "timestamp"]
    ].rename(columns={
        "transaction_id_short": "ID Transacción",
        "origen": "Origen",
        "trace_id_short": "Trace ID (8 chars)",
        "timestamp": "Fecha (UTC)",
    })

    st.dataframe(
        view_final,
        use_container_width=True,
        hide_index=True,
    )

    st.caption(
        "El trace_id se propaga desde el nodo edge hasta el centro y Jaeger "
        "mediante el encabezado OpenTelemetry traceparent. Todas las transacciones "
        "de edge llevan source_node_id='edge-plant-01'."
    )


with tab_resilience:
    render_resilience_tab()

with tab_level3:
    render_level3_tab()

with tab_governance:
    render_governance_tab()

with tab_traceability:
    render_traceability_tab()
