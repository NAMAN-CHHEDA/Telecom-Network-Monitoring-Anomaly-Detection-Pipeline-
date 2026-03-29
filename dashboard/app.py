"""
Network Telemetry Dashboard
Real-time monitoring for telecom network devices.
Reads from the FastAPI backend at localhost:8000.
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import requests
from datetime import datetime

API_BASE = "http://localhost:8000"

st.set_page_config(
    page_title="Network Telemetry Monitor",
    page_icon="📡",
    layout="wide",
)

# ── Helpers ──────────────────────────────────────────────────────────────────

def fetch(endpoint: str, params: dict = None):
    try:
        r = requests.get(f"{API_BASE}{endpoint}", params=params, timeout=5)
        r.raise_for_status()
        return r.json()
    except requests.exceptions.ConnectionError:
        return None
    except Exception:
        return None


def health_ok() -> bool:
    data = fetch("/health")
    return isinstance(data, dict) and data.get("status") == "ok"


def bytes_to_gb(b):
    return round(b / 1e9, 2) if b else 0


def severity_color(score):
    if score >= 0.7:
        return "🔴"
    elif score >= 0.4:
        return "🟡"
    return "🟢"


# ── Header ────────────────────────────────────────────────────────────────────

st.title("📡 Network Telemetry Monitor")
st.caption("Real-time telecom device monitoring · Kafka → PostgreSQL → FastAPI")

# API status badge
if health_ok():
    st.success("API connected · Live data", icon="✅")
else:
    st.error("Cannot reach API at localhost:8000 — make sure `uvicorn api.app:app --port 8000` is running", icon="🚨")
    st.stop()

st.divider()

# ── Fetch Data ────────────────────────────────────────────────────────────────

metrics_raw = fetch("/metrics/devices", {"limit": 1000}) or []
anomalies_raw = fetch("/alerts/anomalies", {"only_anomalies": "false", "limit": 500}) or []

if not metrics_raw:
    st.warning("No metrics data yet. Run the producers first:\n```\npython ingestion/producers.py --mode loop --duration 30\n```")
    st.stop()

df = pd.DataFrame(metrics_raw)
df["hour_bucket"] = pd.to_datetime(df["hour_bucket"], utc=True)
df["total_bytes_in_gb"]  = df["total_bytes_in"].apply(bytes_to_gb)
df["total_bytes_out_gb"] = df["total_bytes_out"].apply(bytes_to_gb)
df["total_throughput_gb"] = df["total_bytes_in_gb"] + df["total_bytes_out_gb"]

df_anom = pd.DataFrame(anomalies_raw) if anomalies_raw else pd.DataFrame()

# ── Sidebar Filters ───────────────────────────────────────────────────────────

with st.sidebar:
    st.header("Filters")
    all_devices = sorted(df["device_id"].unique().tolist())
    selected_devices = st.multiselect("Devices", all_devices, default=all_devices)
    show_anomalies_only = st.toggle("Anomalies only", value=False)
    st.divider()
    if st.button("🔄 Refresh Data"):
        st.rerun()
    st.caption(f"Last refreshed: {datetime.now().strftime('%H:%M:%S')}")

# All hourly rows for selected devices (used in scatter plots and time-series)
filtered = df[df["device_id"].isin(selected_devices)]

# Latest single row per device (used in bar charts and summary table)
latest = (
    filtered.sort_values("hour_bucket", ascending=False)
    .groupby("device_id", as_index=False)
    .first()
)

# ── KPI Row ───────────────────────────────────────────────────────────────────

total_anomalies = len(df_anom[df_anom["is_anomaly"] == True]) if not df_anom.empty and "is_anomaly" in df_anom.columns else 0
# KPIs use latest snapshot per device (not sum across all hours)
avg_cpu          = latest["avg_cpu_pct"].mean()
avg_mem          = latest["avg_memory_pct"].mean()
total_errors     = int(latest["total_errors"].sum())
total_throughput = latest["total_throughput_gb"].sum()

k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Devices Monitored", len(selected_devices))
k2.metric("Avg CPU %",         f"{avg_cpu:.1f}%",   delta=None)
k3.metric("Avg Memory %",      f"{avg_mem:.1f}%",   delta=None)
k4.metric("Total Errors",      f"{total_errors:,}")
k5.metric("Anomalies Flagged", total_anomalies,      delta=None)

st.divider()

# ── Tabs ──────────────────────────────────────────────────────────────────────

tab1, tab2, tab3, tab4 = st.tabs([
    "📊 Device Overview",
    "📈 CPU & Memory",
    "🌐 Network Traffic",
    "🚨 Anomaly Alerts",
])

# ── TAB 1: Device Overview ────────────────────────────────────────────────────

with tab1:
    st.subheader("Device Health Summary")

    summary_rows = []
    for device in selected_devices:
        row = latest[latest["device_id"] == device].iloc[0] if len(latest[latest["device_id"] == device]) > 0 else None
        if row is None:
            continue
        cpu = row["avg_cpu_pct"]
        mem = row["avg_memory_pct"]
        err = int(row["total_errors"])
        thr = row["total_throughput_gb"]
        health = "Critical" if cpu > 80 or err > 800 else ("Warning" if cpu > 60 or err > 400 else "Healthy")
        icon = "🔴" if health == "Critical" else ("🟡" if health == "Warning" else "🟢")
        summary_rows.append({
            "Status": icon,
            "Device":     device,
            "CPU %":      f"{cpu:.1f}%",
            "Memory %":   f"{mem:.1f}%",
            "Errors":     f"{err:,}",
            "Throughput": f"{thr:.1f} GB",
            "Flows":      int(row["flow_count"]),
            "Events":     int(row["event_count"]),
            "Health":     health,
        })

    if summary_rows:
        st.dataframe(pd.DataFrame(summary_rows), use_container_width=True, hide_index=True)

    st.divider()

    col_a, col_b = st.columns(2)

    with col_a:
        st.subheader("CPU % by Device")
        cpu_df = latest[["device_id", "avg_cpu_pct"]].copy().sort_values("avg_cpu_pct", ascending=True)
        fig = px.bar(
            cpu_df, x="avg_cpu_pct", y="device_id", orientation="h",
            color="avg_cpu_pct",
            color_continuous_scale=["#2ecc71", "#f39c12", "#e74c3c"],
            range_color=[0, 100],
            labels={"avg_cpu_pct": "CPU %", "device_id": "Device"},
        )
        fig.add_vline(x=80, line_dash="dash", line_color="red",    annotation_text="Critical (80%)")
        fig.add_vline(x=60, line_dash="dash", line_color="orange", annotation_text="Warning (60%)")
        fig.update_coloraxes(showscale=False)
        fig.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=280)
        st.plotly_chart(fig, use_container_width=True)

    with col_b:
        st.subheader("Memory % by Device")
        mem_df = latest[["device_id", "avg_memory_pct"]].copy().sort_values("avg_memory_pct", ascending=True)
        fig2 = px.bar(
            mem_df, x="avg_memory_pct", y="device_id", orientation="h",
            color="avg_memory_pct",
            color_continuous_scale=["#3498db", "#f39c12", "#e74c3c"],
            range_color=[0, 100],
            labels={"avg_memory_pct": "Memory %", "device_id": "Device"},
        )
        fig2.add_vline(x=85, line_dash="dash", line_color="red", annotation_text="Critical (85%)")
        fig2.update_coloraxes(showscale=False)
        fig2.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=280)
        st.plotly_chart(fig2, use_container_width=True)

# ── TAB 2: CPU & Memory ───────────────────────────────────────────────────────

with tab2:
    st.subheader("CPU vs Memory — All Devices")

    scatter_df = filtered.copy()
    scatter_df["error_size"] = scatter_df["total_errors"].clip(lower=10)

    fig3 = px.scatter(
        scatter_df,
        x="avg_cpu_pct", y="avg_memory_pct",
        color="device_id", size="error_size",
        hover_data=["total_errors", "flow_count", "event_count"],
        labels={"avg_cpu_pct": "CPU %", "avg_memory_pct": "Memory %", "device_id": "Device"},
        size_max=40,
    )
    fig3.add_hline(y=85, line_dash="dash", line_color="red",    annotation_text="Memory Critical")
    fig3.add_vline(x=80, line_dash="dash", line_color="orange", annotation_text="CPU Critical")
    fig3.update_layout(height=420)
    st.plotly_chart(fig3, use_container_width=True)
    st.caption("Bubble size = total errors. Top-right quadrant = high-risk devices.")

    st.divider()
    st.subheader("Error Count by Device")

    err_df = latest[["device_id", "total_errors"]].sort_values("total_errors", ascending=False)
    fig4 = px.bar(
        err_df, x="device_id", y="total_errors",
        color="total_errors",
        color_continuous_scale=["#2ecc71", "#f39c12", "#e74c3c"],
        labels={"total_errors": "Total Errors", "device_id": "Device"},
    )
    fig4.update_coloraxes(showscale=False)
    fig4.update_layout(height=300, margin=dict(t=10))
    st.plotly_chart(fig4, use_container_width=True)

# ── TAB 3: Network Traffic ────────────────────────────────────────────────────

with tab3:
    st.subheader("Throughput by Device (GB)")

    col_c, col_d = st.columns(2)

    with col_c:
        thr_df = latest[["device_id", "total_bytes_in_gb", "total_bytes_out_gb"]].copy()
        thr_melt = thr_df.melt(id_vars="device_id", var_name="direction", value_name="GB")
        thr_melt["direction"] = thr_melt["direction"].map({
            "total_bytes_in_gb":  "Inbound",
            "total_bytes_out_gb": "Outbound",
        })
        fig5 = px.bar(
            thr_melt, x="device_id", y="GB", color="direction",
            barmode="group",
            color_discrete_map={"Inbound": "#3498db", "Outbound": "#e67e22"},
            labels={"device_id": "Device", "GB": "Throughput (GB)"},
        )
        fig5.update_layout(height=320, margin=dict(t=10))
        st.plotly_chart(fig5, use_container_width=True)

    with col_d:
        pie_df = latest[["device_id", "total_throughput_gb"]].sort_values("total_throughput_gb", ascending=False)
        fig6 = px.pie(
            pie_df, values="total_throughput_gb", names="device_id",
            title="Traffic Share per Device",
            color_discrete_sequence=px.colors.qualitative.Set2,
        )
        fig6.update_layout(height=320, margin=dict(t=40))
        st.plotly_chart(fig6, use_container_width=True)

    st.divider()
    st.subheader("Flow Count vs Event Count")
    flow_df = latest[["device_id", "flow_count", "event_count"]].copy()
    flow_melt = flow_df.melt(id_vars="device_id", var_name="type", value_name="count")
    flow_melt["type"] = flow_melt["type"].map({"flow_count": "NetFlow Records", "event_count": "Syslog Events"})
    fig7 = px.bar(
        flow_melt, x="device_id", y="count", color="type",
        barmode="group",
        color_discrete_map={"NetFlow Records": "#9b59b6", "Syslog Events": "#1abc9c"},
        labels={"device_id": "Device", "count": "Count"},
    )
    fig7.update_layout(height=300, margin=dict(t=10))
    st.plotly_chart(fig7, use_container_width=True)

# ── TAB 4: Anomaly Alerts ─────────────────────────────────────────────────────

with tab4:
    st.subheader("Anomaly Detection Results")
    st.caption("Powered by Isolation Forest — negative score = anomaly (score < 0)")

    if df_anom.empty:
        st.info("No anomaly scores yet. The ML pipeline needs to run first.\n\nOnce you have enough data, run the anomaly scoring script to populate this tab.")
    else:
        df_anom["ts"] = pd.to_datetime(df_anom["ts"], utc=True)
        df_anom_filtered = df_anom[df_anom["device_id"].isin(selected_devices)]

        if show_anomalies_only:
            df_anom_filtered = df_anom_filtered[df_anom_filtered["is_anomaly"] == True]

        anomaly_count = int(df_anom_filtered["is_anomaly"].sum()) if "is_anomaly" in df_anom_filtered.columns else 0
        total_scored  = len(df_anom_filtered)

        col_e, col_f = st.columns(2)
        col_e.metric("Total Scored",    total_scored)
        col_f.metric("Anomalies Found", anomaly_count)

        if not df_anom_filtered.empty:
            fig8 = px.scatter(
                df_anom_filtered,
                x="ts", y="score",
                color="is_anomaly",
                symbol="device_id",
                color_discrete_map={True: "#e74c3c", False: "#2ecc71"},
                labels={"ts": "Time", "score": "Anomaly Score", "is_anomaly": "Anomaly", "device_id": "Device"},
                hover_data=["device_id"],
            )
            fig8.add_hline(y=0, line_dash="dash", line_color="red", annotation_text="Anomaly threshold (score = 0)")
            fig8.update_layout(height=380, margin=dict(t=10))
            st.plotly_chart(fig8, use_container_width=True)

            st.subheader("Anomaly Records")
            display_cols = ["device_id", "ts", "score", "is_anomaly"]
            show_df = df_anom_filtered[[c for c in display_cols if c in df_anom_filtered.columns]].copy()
            show_df["score"] = show_df["score"].round(4)
            show_df["status"] = show_df["is_anomaly"].map({True: "🔴 ANOMALY", False: "🟢 Normal"})
            st.dataframe(show_df.drop(columns=["is_anomaly"]), use_container_width=True, hide_index=True)

# ── Footer ────────────────────────────────────────────────────────────────────

st.divider()
st.caption("Network Telemetry Data Fabric · Kafka + PostgreSQL + FastAPI + Streamlit")
