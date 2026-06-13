"""
============================================================
Streamlit Dashboard: Real-Time E-Commerce Transaction Monitoring
File: dashboard/app.py
============================================================
Menampilkan:
  - KPI Cards: total transaksi, fraud, revenue
  - Transaksi per kategori (bar chart)
  - Time series transaksi per menit (line chart)
  - Tabel fraud alerts terbaru
  - Auto-refresh setiap 5 detik
"""

import os
import time
import logging
from datetime import datetime

import pandas as pd
import psycopg2
import psycopg2.extras
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots

# ─────────────────────────────────────────
# KONFIGURASI HALAMAN
# ─────────────────────────────────────────
st.set_page_config(
    page_title  = "E-Commerce Transaction Monitor",
    page_icon   = "🛒",
    layout      = "wide",
    initial_sidebar_state = "expanded",
)

# ─────────────────────────────────────────
# CUSTOM CSS
# ─────────────────────────────────────────
st.markdown("""
<style>
    /* Main background */
    .main { background-color: #0e1117; }

    /* KPI Cards */
    .kpi-card {
        background: linear-gradient(135deg, #1e2130, #252a3a);
        border-radius: 12px;
        padding: 20px 24px;
        border: 1px solid #2d3454;
        margin-bottom: 10px;
    }
    .kpi-value {
        font-size: 2.2rem;
        font-weight: 700;
        margin: 6px 0 2px 0;
    }
    .kpi-label {
        font-size: 0.85rem;
        color: #8892b0;
        text-transform: uppercase;
        letter-spacing: 0.08em;
    }
    .kpi-delta {
        font-size: 0.8rem;
        margin-top: 4px;
    }

    /* Status badges */
    .badge-fraud    { color: #ff4b4b; font-weight: 600; }
    .badge-valid    { color: #00d26a; font-weight: 600; }
    .badge-invalid  { color: #ffa500; font-weight: 600; }
    .badge-critical { color: #ff0000; font-weight: 700; }
    .badge-high     { color: #ff4b4b; font-weight: 600; }
    .badge-medium   { color: #ffa500; font-weight: 600; }
    .badge-low      { color: #ffdd57; font-weight: 600; }

    /* Section headers */
    .section-header {
        font-size: 1.1rem;
        font-weight: 600;
        color: #cdd9e5;
        border-left: 3px solid #4c8cf5;
        padding-left: 10px;
        margin: 20px 0 12px 0;
    }

    /* Live badge */
    .live-badge {
        display: inline-block;
        background: #ff4b4b;
        color: white;
        font-size: 0.7rem;
        padding: 2px 8px;
        border-radius: 10px;
        font-weight: 700;
        animation: pulse 1.5s infinite;
        margin-left: 8px;
    }
    @keyframes pulse {
        0%   { opacity: 1; }
        50%  { opacity: 0.5; }
        100% { opacity: 1; }
    }

    /* Scrollable table */
    .fraud-table { max-height: 300px; overflow-y: auto; }

    /* Streamlit overrides */
    div[data-testid="metric-container"] {
        background: #1e2130;
        border: 1px solid #2d3454;
        border-radius: 10px;
        padding: 16px;
    }
    .stDataFrame { background: #1e2130; }
</style>
""", unsafe_allow_html=True)

# ─────────────────────────────────────────
# KONEKSI DATABASE
# ─────────────────────────────────────────
DB_CONFIG = {
    "host":     os.getenv("DB_HOST",     "localhost"),
    "port":     int(os.getenv("DB_PORT", "5432")),
    "dbname":   os.getenv("DB_NAME",     "ecommerce_db"),
    "user":     os.getenv("DB_USER",     "kafka_user"),
    "password": os.getenv("DB_PASSWORD", "kafka_password123"),
}

@st.cache_resource
def get_connection_pool():
    """Buat koneksi ke PostgreSQL (di-cache oleh Streamlit)."""
    return DB_CONFIG

def get_conn():
    """Dapatkan koneksi baru ke database."""
    return psycopg2.connect(**DB_CONFIG)

def fetch_df(query: str, params=None) -> pd.DataFrame:
    """Eksekusi query dan return DataFrame. Return empty DF jika error."""
    try:
        conn = get_conn()
        df = pd.read_sql_query(query, conn, params=params)
        conn.close()
        return df
    except Exception as e:
        st.error(f"Database error: {e}")
        return pd.DataFrame()

# ─────────────────────────────────────────
# QUERY FUNCTIONS
# ─────────────────────────────────────────
def get_kpi_stats() -> dict:
    """Ambil KPI utama dari view v_recent_stats."""
    df = fetch_df("SELECT * FROM v_recent_stats")
    if df.empty:
        return {
            "total_transactions": 0, "total_fraud": 0,
            "total_valid": 0, "total_invalid": 0,
            "total_revenue": 0, "avg_transaction_value": 0,
            "last_updated": None
        }
    row = df.iloc[0]
    return {
        "total_transactions":   int(row.get("total_transactions", 0)),
        "total_fraud":          int(row.get("total_fraud", 0)),
        "total_valid":          int(row.get("total_valid", 0)),
        "total_invalid":        int(row.get("total_invalid", 0)),
        "total_revenue":        float(row.get("total_revenue", 0)),
        "avg_transaction_value": float(row.get("avg_transaction_value", 0)),
        "last_updated":         row.get("last_updated"),
    }

def get_transactions_by_category() -> pd.DataFrame:
    """Transaksi per kategori (1 jam terakhir)."""
    return fetch_df("SELECT * FROM v_transactions_by_category")

def get_transactions_per_minute() -> pd.DataFrame:
    """Transaksi per menit untuk time series."""
    return fetch_df("SELECT * FROM v_transactions_per_minute")

def get_recent_fraud() -> pd.DataFrame:
    """50 fraud alert terbaru."""
    return fetch_df("SELECT * FROM v_recent_fraud")

def get_recent_transactions(limit: int = 20) -> pd.DataFrame:
    """Transaksi terbaru."""
    return fetch_df(f"""
        SELECT
            transaction_id,
            username,
            category,
            product_name,
            amount,
            payment_method,
            status,
            is_fraud,
            fraud_score,
            raw_timestamp
        FROM transactions
        ORDER BY processed_at DESC
        LIMIT {limit}
    """)

def get_fraud_by_hour() -> pd.DataFrame:
    """Fraud per jam untuk heatmap."""
    return fetch_df("""
        SELECT
            EXTRACT(HOUR FROM raw_timestamp AT TIME ZONE 'Asia/Jakarta') AS hour_wib,
            COUNT(*) AS total,
            COUNT(*) FILTER (WHERE is_fraud = TRUE) AS fraud_count
        FROM transactions
        WHERE processed_at >= NOW() - INTERVAL '24 hours'
        GROUP BY 1
        ORDER BY 1
    """)

def get_payment_method_stats() -> pd.DataFrame:
    """Statistik per metode pembayaran."""
    return fetch_df("""
        SELECT
            payment_method,
            COUNT(*) AS total,
            COUNT(*) FILTER (WHERE is_fraud = TRUE) AS fraud_count,
            ROUND(AVG(amount)::numeric, 0) AS avg_amount
        FROM transactions
        WHERE processed_at >= NOW() - INTERVAL '1 hour'
          AND status != 'invalid'
        GROUP BY payment_method
        ORDER BY total DESC
    """)

# ─────────────────────────────────────────
# FORMAT HELPER
# ─────────────────────────────────────────
def fmt_rupiah(value: float) -> str:
    if value >= 1_000_000_000:
        return f"Rp {value/1_000_000_000:.1f}M"
    elif value >= 1_000_000:
        return f"Rp {value/1_000_000:.1f}Jt"
    else:
        return f"Rp {value:,.0f}"

def fmt_number(value: int) -> str:
    if value >= 1_000_000:
        return f"{value/1_000_000:.1f}M"
    elif value >= 1_000:
        return f"{value/1_000:.1f}K"
    return str(value)

# ─────────────────────────────────────────
# SIDEBAR
# ─────────────────────────────────────────
with st.sidebar:
    st.markdown("## ⚙️ Pengaturan")
    st.markdown("---")

    auto_refresh = st.toggle("🔄 Auto Refresh", value=True)
    refresh_interval = st.select_slider(
        "Interval Refresh",
        options=[3, 5, 10, 15, 30],
        value=5,
        format_func=lambda x: f"{x} detik"
    )

    st.markdown("---")
    st.markdown("### 📡 Koneksi")
    try:
        conn_test = get_conn()
        conn_test.close()
        st.success("✅ PostgreSQL Terhubung")
    except Exception:
        st.error("❌ Database Tidak Terhubung")

    st.markdown("---")
    st.markdown("### 🏗️ Arsitektur")
    st.code("""
Producer (Python)
      ↓ 30 TPS
  Apache Kafka
  3 Partitions
      ↓
Consumer (Python)
  + Fraud Detection
  + Filtering
  + Enrichment
      ↓
  PostgreSQL
      ↓
Streamlit Dashboard
    """, language="text")

    st.markdown("---")
    st.caption("📌 Real-Time E-Commerce Monitoring")
    st.caption("🎓 Tugas Besar Big Data")

# ─────────────────────────────────────────
# MAIN DASHBOARD
# ─────────────────────────────────────────

# ── Header ──────────────────────────────────────────────────────────
col_title, col_time = st.columns([3, 1])
with col_title:
    st.markdown(
        '## 🛒 Real-Time E-Commerce Transaction Monitor'
        '<span class="live-badge">● LIVE</span>',
        unsafe_allow_html=True
    )
with col_time:
    st.markdown(
        f'<div style="text-align:right; color:#8892b0; padding-top:8px;">'
        f'🕐 {datetime.now().strftime("%d %b %Y, %H:%M:%S")}</div>',
        unsafe_allow_html=True
    )

st.markdown("---")

# ── Ambil semua data ────────────────────────────────────────────────
kpi          = get_kpi_stats()
df_category  = get_transactions_by_category()
df_timeseries = get_transactions_per_minute()
df_fraud     = get_recent_fraud()
df_recent    = get_recent_transactions(20)
df_payment   = get_payment_method_stats()

# ── ROW 1: KPI CARDS ────────────────────────────────────────────────
st.markdown('<div class="section-header">📊 Key Performance Indicators (1 Jam Terakhir)</div>',
            unsafe_allow_html=True)

c1, c2, c3, c4, c5, c6 = st.columns(6)

fraud_rate = (kpi["total_fraud"] / kpi["total_transactions"] * 100) if kpi["total_transactions"] > 0 else 0
invalid_rate = (kpi["total_invalid"] / kpi["total_transactions"] * 100) if kpi["total_transactions"] > 0 else 0

with c1:
    st.metric(
        label = "🔢 Total Transaksi",
        value = fmt_number(kpi["total_transactions"]),
        delta = "1 jam terakhir"
    )
with c2:
    st.metric(
        label = "✅ Transaksi Valid",
        value = fmt_number(kpi["total_valid"]),
        delta = f"{100 - fraud_rate - invalid_rate:.1f}%",
    )
with c3:
    st.metric(
        label = "🚨 Transaksi Fraud",
        value = fmt_number(kpi["total_fraud"]),
        delta = f"{fraud_rate:.1f}% fraud rate",
        delta_color = "inverse"
    )
with c4:
    st.metric(
        label = "⚠️ Transaksi Invalid",
        value = fmt_number(kpi["total_invalid"]),
        delta = f"{invalid_rate:.1f}% invalid rate",
        delta_color = "inverse"
    )
with c5:
    st.metric(
        label = "💰 Total Revenue",
        value = fmt_rupiah(kpi["total_revenue"]),
        delta = "transaksi valid"
    )
with c6:
    st.metric(
        label = "📈 Rata-rata Nilai",
        value = fmt_rupiah(kpi["avg_transaction_value"]),
        delta = "per transaksi"
    )

st.markdown("---")

# ── ROW 2: TIME SERIES + KATEGORI ──────────────────────────────────
col_ts, col_cat = st.columns([3, 2])

with col_ts:
    st.markdown('<div class="section-header">📈 Transaksi per Menit (30 Menit Terakhir)</div>',
                unsafe_allow_html=True)
    if not df_timeseries.empty:
        fig_ts = make_subplots(specs=[[{"secondary_y": True}]])

        fig_ts.add_trace(
            go.Scatter(
                x    = pd.to_datetime(df_timeseries["minute_bucket"]),
                y    = df_timeseries["total"],
                name = "Total Transaksi",
                line = dict(color="#4c8cf5", width=2),
                fill = "tozeroy",
                fillcolor = "rgba(76,140,245,0.1)"
            ),
            secondary_y = False
        )
        fig_ts.add_trace(
            go.Scatter(
                x    = pd.to_datetime(df_timeseries["minute_bucket"]),
                y    = df_timeseries["fraud_count"],
                name = "Fraud",
                line = dict(color="#ff4b4b", width=2, dash="dot"),
                mode = "lines+markers",
                marker = dict(size=5)
            ),
            secondary_y = False
        )
        fig_ts.add_trace(
            go.Bar(
                x         = pd.to_datetime(df_timeseries["minute_bucket"]),
                y         = df_timeseries["revenue"],
                name      = "Revenue (Rp)",
                marker_color = "rgba(0,210,106,0.3)",
                opacity   = 0.5,
            ),
            secondary_y = True
        )

        fig_ts.update_layout(
            template      = "plotly_dark",
            paper_bgcolor = "rgba(0,0,0,0)",
            plot_bgcolor  = "rgba(0,0,0,0)",
            height        = 300,
            margin        = dict(l=0, r=0, t=10, b=0),
            legend        = dict(orientation="h", y=-0.2),
            hovermode     = "x unified",
        )
        fig_ts.update_yaxes(title_text="Jumlah Transaksi", secondary_y=False,
                             gridcolor="#1e2130")
        fig_ts.update_yaxes(title_text="Revenue (Rp)", secondary_y=True)

        st.plotly_chart(fig_ts, use_container_width=True)
    else:
        st.info("⏳ Menunggu data transaksi...")

with col_cat:
    st.markdown('<div class="section-header">🗂️ Transaksi per Kategori</div>',
                unsafe_allow_html=True)
    if not df_category.empty:
        fig_cat = px.bar(
            df_category,
            x          = "total",
            y          = "category",
            orientation = "h",
            color      = "fraud_count",
            color_continuous_scale = "RdYlGn_r",
            labels     = {"total": "Jumlah", "category": "Kategori",
                          "fraud_count": "Fraud"},
            text       = "total",
        )
        fig_cat.update_traces(textposition="outside")
        fig_cat.update_layout(
            template      = "plotly_dark",
            paper_bgcolor = "rgba(0,0,0,0)",
            plot_bgcolor  = "rgba(0,0,0,0)",
            height        = 300,
            margin        = dict(l=0, r=0, t=10, b=0),
            coloraxis_showscale = False,
            yaxis         = dict(categoryorder="total ascending"),
        )
        st.plotly_chart(fig_cat, use_container_width=True)
    else:
        st.info("⏳ Menunggu data kategori...")

st.markdown("---")

# ── ROW 3: FRAUD TABLE + PAYMENT PIE ────────────────────────────────
col_fraud, col_pay = st.columns([3, 2])

with col_fraud:
    st.markdown(
        f'<div class="section-header">🚨 Fraud Alerts Terbaru'
        f'&nbsp;&nbsp;<span style="font-size:0.85rem; color:#ff4b4b; font-weight:400;">'
        f'({len(df_fraud)} alerts)</span></div>',
        unsafe_allow_html=True
    )
    if not df_fraud.empty:
        display_df = df_fraud.copy()

        # Format kolom
        if "amount" in display_df.columns:
            display_df["amount"] = display_df["amount"].apply(
                lambda x: f"Rp {float(x):,.0f}" if pd.notna(x) else "-"
            )
        if "fraud_score" in display_df.columns:
            display_df["fraud_score"] = display_df["fraud_score"].apply(
                lambda x: f"{float(x):.0f}/100" if pd.notna(x) else "-"
            )
        if "alerted_at" in display_df.columns:
            display_df["alerted_at"] = pd.to_datetime(
                display_df["alerted_at"]
            ).dt.strftime("%H:%M:%S")

        if "fraud_reasons" in display_df.columns:
            display_df["fraud_reasons"] = display_df["fraud_reasons"].apply(
                lambda x: ", ".join(x) if isinstance(x, list) else str(x)
            )

        # Rename columns
        rename_map = {
            "transaction_id": "ID Transaksi",
            "username":       "User",
            "amount":         "Nilai",
            "fraud_score":    "Score",
            "alert_severity": "Severity",
            "alerted_at":     "Waktu",
            "fraud_reasons":  "Alasan",
        }
        display_df = display_df.rename(columns=rename_map)
        cols_show  = [c for c in rename_map.values() if c in display_df.columns]

        st.dataframe(
            display_df[cols_show].head(15),
            use_container_width = True,
            height              = 300,
            column_config       = {
                "Score":    st.column_config.ProgressColumn("Score", min_value=0, max_value=100),
                "Severity": st.column_config.TextColumn("Severity"),
            }
        )
    else:
        st.success("✅ Tidak ada fraud alert saat ini")

with col_pay:
    st.markdown('<div class="section-header">💳 Metode Pembayaran</div>',
                unsafe_allow_html=True)
    if not df_payment.empty:
        fig_pay = px.pie(
            df_payment,
            values = "total",
            names  = "payment_method",
            hole   = 0.45,
            color_discrete_sequence = px.colors.qualitative.Set3,
        )
        fig_pay.update_traces(
            textposition = "inside",
            textinfo     = "percent+label",
            hovertemplate = "<b>%{label}</b><br>Total: %{value}<br>%{percent}<extra></extra>",
        )
        fig_pay.update_layout(
            template      = "plotly_dark",
            paper_bgcolor = "rgba(0,0,0,0)",
            plot_bgcolor  = "rgba(0,0,0,0)",
            height        = 300,
            margin        = dict(l=0, r=0, t=10, b=0),
            showlegend    = False,
        )
        fig_pay.add_annotation(
            text      = "Metode<br>Bayar",
            x         = 0.5, y = 0.5,
            font_size = 12,
            showarrow = False,
            font_color = "#cdd9e5"
        )
        st.plotly_chart(fig_pay, use_container_width=True)
    else:
        st.info("⏳ Menunggu data...")

st.markdown("---")

# ── ROW 4: TRANSAKSI TERBARU ────────────────────────────────────────
st.markdown('<div class="section-header">🔍 20 Transaksi Terbaru</div>',
            unsafe_allow_html=True)

if not df_recent.empty:
    display_recent = df_recent.copy()

    if "amount" in display_recent.columns:
        display_recent["amount"] = display_recent["amount"].apply(
            lambda x: f"Rp {float(x):,.0f}" if pd.notna(x) else "-"
        )
    if "raw_timestamp" in display_recent.columns:
        display_recent["raw_timestamp"] = pd.to_datetime(
            display_recent["raw_timestamp"]
        ).dt.strftime("%H:%M:%S")
    if "is_fraud" in display_recent.columns:
        display_recent["is_fraud"] = display_recent["is_fraud"].map(
            {True: "🚨 Ya", False: "✅ Tidak"}
        )
    if "fraud_score" in display_recent.columns:
        display_recent["fraud_score"] = display_recent["fraud_score"].apply(
            lambda x: f"{float(x):.0f}" if pd.notna(x) else "0"
        )

    rename_recent = {
        "transaction_id": "ID Transaksi",
        "username":       "User",
        "category":       "Kategori",
        "product_name":   "Produk",
        "amount":         "Nilai",
        "payment_method": "Pembayaran",
        "status":         "Status",
        "is_fraud":       "Fraud?",
        "fraud_score":    "F-Score",
        "raw_timestamp":  "Waktu",
    }
    display_recent = display_recent.rename(columns=rename_recent)
    cols_recent    = [c for c in rename_recent.values() if c in display_recent.columns]

    st.dataframe(
        display_recent[cols_recent],
        use_container_width = True,
        height              = 280,
        column_config       = {
            "F-Score": st.column_config.ProgressColumn("F-Score", min_value=0, max_value=100),
        }
    )
else:
    st.info("⏳ Menunggu data transaksi dari Kafka...")

# ── FOOTER ──────────────────────────────────────────────────────────
st.markdown("---")
fcol1, fcol2, fcol3 = st.columns(3)
with fcol1:
    st.caption("🎓 Tugas Besar Big Data - Teknik Informatika")
with fcol2:
    last_upd = kpi.get("last_updated")
    if last_upd:
        st.caption(f"🔄 Data terakhir diperbarui: {pd.to_datetime(last_upd).strftime('%H:%M:%S')}")
    else:
        st.caption("🔄 Menunggu data pertama...")
with fcol3:
    st.caption("🏗️ Stack: Python · Kafka · PostgreSQL · Streamlit")

# ── AUTO REFRESH ─────────────────────────────────────────────────────
if auto_refresh:
    time.sleep(refresh_interval)
    st.rerun()
