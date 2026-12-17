import os
import hashlib
import re
import shutil
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv
from minio import Minio

# ============================================================
# INTERNET NERVE
# Business objectives:
# 1. Packet Loss Analysis
# 2. Network Latency Analysis
# ============================================================

st.set_page_config(
    page_title="INTERNET NERVE | Network Performance",
    page_icon="🌐",
    layout="wide",
    initial_sidebar_state="expanded",
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

CACHE_DIR = PROJECT_ROOT / "data" / "dashboard_cache"
CACHE_DIR.mkdir(parents=True, exist_ok=True)

GOLD_BUCKET = "internet-nerve-gold"
ATLAS_SOURCE_PREFIX = "ripe_atlas/"

COLORS = {
    "background": "#080D14",
    "green": "#35E69A",
    "red": "#FF6378",
    "blue": "#43BDF5",
    "text": "#E7EFF7",
    "muted": "#8CA1B5",
}

st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');
    html, body, [class*="css"] { font-family: 'Inter', sans-serif; }
    .stApp {
        background: radial-gradient(ellipse at 10% 0%, #102333 0%, transparent 35%),
                    radial-gradient(ellipse at 95% 10%, #10271F 0%, transparent 30%),
                    #080D14;
        color: #E7EFF7;
    }
    [data-testid="stSidebar"] { background: #0B131D; border-right: 1px solid #263D50; }
    h1, h2, h3 { color: #E7EFF7 !important; }
    .hero {
        background: linear-gradient(120deg, #102333, #101A26 60%, #10271F);
        border: 1px solid #294256; border-radius: 18px;
        padding: 26px 30px; margin-bottom: 20px;
    }
    .hero-title { font-size: 32px; font-weight: 800; letter-spacing: 2px; color: #F0F7FF; }
    .hero-subtitle { color: #43BDF5; font-size: 12px; letter-spacing: 2px; font-weight: 700; margin-top: 8px; }
    .hero-description { color: #A7B9C9; font-size: 13px; line-height: 1.8; margin-top: 12px; }
    .metric-card {
        background: linear-gradient(145deg, #142333, #0E1823);
        border: 1px solid #263D50; border-radius: 14px;
        padding: 17px 19px; min-height: 112px;
    }
    .metric-label { color: #8CA1B5; font-size: 11px; font-weight: 700; letter-spacing: 1px; text-transform: uppercase; }
    .metric-value { font-size: 27px; font-weight: 800; margin-top: 10px; }
    .metric-note { color: #8CA1B5; font-size: 11px; margin-top: 5px; }
    .section-heading {
        font-size: 17px; font-weight: 700; color: #E7EFF7;
        border-left: 3px solid #35E69A; padding-left: 12px; margin: 24px 0 14px 0;
    }
    .stButton > button { background: #123D31; color: #35E69A; border: 1px solid #267D59; border-radius: 8px; }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_resource
def get_silo_client():
    endpoint = os.getenv("SILO_ENDPOINT", "localhost:9000")
    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")
    if not access_key or not secret_key:
        raise RuntimeError("SILO credentials missing. Check your .env file.")
    return Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=False)


def get_latest_atlas_gold_prefix():
    client = get_silo_client()
    prefixes = set()
    for obj in client.list_objects(GOLD_BUCKET, prefix=ATLAS_SOURCE_PREFIX, recursive=True):
        if not obj.object_name.endswith(".parquet"):
            continue
        parts = obj.object_name.split("/")
        if len(parts) < 4 or not parts[1].startswith("run_date="):
            continue
        stamp = parts[1].replace("run_date=", "", 1)
        if re.fullmatch(r"\d{8}_\d{6}", stamp):
            prefixes.add("/".join(parts[:2]) + "/")
    if not prefixes:
        raise RuntimeError("No RIPE Atlas Gold Parquet run found in Silo.")
    return max(prefixes)


def download_parquet_dataset(prefix, dataset_name):
    client = get_silo_client()
    local_dir = CACHE_DIR / dataset_name
    local_dir.mkdir(parents=True, exist_ok=True)
    objects = [
        obj for obj in client.list_objects(GOLD_BUCKET, prefix=prefix, recursive=True)
        if obj.object_name.endswith(".parquet")
    ]
    frames = []
    for obj in objects:
        filename = Path(obj.object_name).name
        digest = hashlib.sha256(obj.object_name.encode("utf-8")).hexdigest()[:16]
        local_path = local_dir / f"{digest}_{filename}"
        if not local_path.exists() or local_path.stat().st_size != obj.size:
            local_path.unlink(missing_ok=True)
            client.fget_object(GOLD_BUCKET, obj.object_name, str(local_path))
        if local_path.stat().st_size != obj.size:
            local_path.unlink(missing_ok=True)
            raise RuntimeError(f"Downloaded file size mismatch: {obj.object_name}")
        frames.append(pd.read_parquet(local_path))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


@st.cache_data(ttl=60, show_spinner=False)
def load_dashboard_data(refresh_key):
    latest_prefix = get_latest_atlas_gold_prefix()
    disruption = download_parquet_dataset(
        latest_prefix + "disruption_intelligence/",
        "atlas_disruption_intelligence",
    )
    reliability = download_parquet_dataset(
        latest_prefix + "connectivity_reliability/",
        "atlas_connectivity_reliability",
    )
    return {
        "disruption": disruption,
        "reliability": reliability,
        "gold_prefix": latest_prefix,
        "loaded_at": datetime.now(timezone.utc).isoformat(),
    }


def find_column(df, candidates):
    if df is None or df.empty:
        return None
    lower_map = {str(c).lower(): c for c in df.columns}
    for candidate in candidates:
        if candidate in df.columns:
            return candidate
        if candidate.lower() in lower_map:
            return lower_map[candidate.lower()]
    return None


def numeric_series(df, column):
    if not column or column not in df.columns:
        return pd.Series(dtype="float64")
    return pd.to_numeric(df[column], errors="coerce")


def metric_card(label, value, note, accent):
    st.markdown(
        f"""
        <div class="metric-card" style="border-top:3px solid {accent};">
            <div class="metric-label">{label}</div>
            <div class="metric-value" style="color:{accent};">{value}</div>
            <div class="metric-note">{note}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def heading(text):
    st.markdown(f'<div class="section-heading">{text}</div>', unsafe_allow_html=True)


def format_num(value, decimals=2):
    if value is None or pd.isna(value):
        return "N/A"
    return f"{value:,.{decimals}f}"


def prepare_data(df):
    data = df.copy()
    sent_col = find_column(data, ["total_packets_sent", "packets_sent"])
    received_col = find_column(data, ["total_packets_received", "packets_received"])
    loss_pct_col = find_column(data, ["packet_loss_pct", "packet_loss_percentage", "packet_loss_percent"])
    latency_col = find_column(data, ["average_latency_ms", "avg_rtt", "avg_latency_ms", "average_latency"])
    max_latency_col = find_column(data, ["maximum_latency_ms", "max_latency_ms", "max_rtt"])
    valid_count_col = find_column(data, ["valid_latency_records"])
    destination_col = find_column(data, ["destination_name", "destination", "destination_ip", "measurement_id"])
    time_col = find_column(data, ["measurement_hour", "measurement_time_utc", "timestamp", "measurement_time"])

    if sent_col:
        data["_sent"] = numeric_series(data, sent_col).fillna(0)
    else:
        data["_sent"] = 0.0
    if received_col:
        data["_received"] = numeric_series(data, received_col).fillna(0)
    else:
        data["_received"] = 0.0

    if sent_col and received_col:
        data["_lost"] = (data["_sent"] - data["_received"]).clip(lower=0)
        data["_loss_pct"] = (data["_lost"] / data["_sent"].replace(0, pd.NA)) * 100
    elif loss_pct_col:
        data["_loss_pct"] = numeric_series(data, loss_pct_col)
        data["_lost"] = pd.NA
    else:
        data["_lost"] = pd.NA
        data["_loss_pct"] = pd.NA

    data["_latency"] = numeric_series(data, latency_col) if latency_col else pd.NA
    data["_max_latency"] = numeric_series(data, max_latency_col) if max_latency_col else data["_latency"]
    data["_valid_count"] = numeric_series(data, valid_count_col) if valid_count_col else 1
    data["_destination"] = data[destination_col].fillna("Unknown").astype(str) if destination_col else "Unknown"
    data["_time"] = pd.to_datetime(data[time_col], errors="coerce", utc=True) if time_col else pd.NaT
    return data


# ---------------- Sidebar ----------------
with st.sidebar:
    st.markdown("## 🌐 INTERNET NERVE")
    st.caption("NETWORK PERFORMANCE ANALYTICS")
    page = st.radio(
        "BUSINESS OBJECTIVES",
        ["Packet Loss Analysis", "Network Latency Analysis"],
    )
    st.markdown("---")
    st.markdown("**DATA SOURCE**")
    st.write("RIPE Atlas")
    st.write("Silo Object Storage")
    refresh = st.button("↻ REFRESH DATA", use_container_width=True)
    st.caption("Only the two approved business objectives are shown.")


if refresh:
    st.cache_data.clear()
    if CACHE_DIR.exists():
        shutil.rmtree(CACHE_DIR)
    CACHE_DIR.mkdir(parents=True, exist_ok=True)

refresh_key = datetime.now().timestamp() if refresh else 0

st.markdown(
    """
    <div class="hero">
        <div class="hero-title">INTERNET NERVE</div>
        <div class="hero-subtitle">NETWORK PERFORMANCE MONITORING PLATFORM</div>
        <div class="hero-description">
            Analyse RIPE Atlas measurements to quantify packet loss and network latency.
            The dashboard focuses on two measurable business objectives.
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)

try:
    with st.spinner("Connecting to Silo and loading RIPE Atlas Gold data..."):
        datasets = load_dashboard_data(refresh_key)
except Exception as error:
    st.error(f"Unable to load RIPE Atlas Gold data: {error}")
    st.info("Check that Docker/Silo is running, your .env credentials are correct, and the Atlas Gold pipeline has completed.")
    st.stop()

raw = datasets["disruption"]
if raw.empty:
    raw = datasets["reliability"]
    st.warning("The disruption_intelligence dataset is empty. Showing available connectivity_reliability records instead.")

if raw.empty:
    st.error("No RIPE Atlas Gold records are available. Run the Atlas Silver-to-Gold pipeline first.")
    st.stop()

df = prepare_data(raw)

with st.expander("DATA PIPELINE INFORMATION"):
    st.write("**Latest Atlas Gold run:**", datasets["gold_prefix"])
    st.write("**Records loaded:**", f"{len(raw):,}")
    st.write("**Loaded at (UTC):**", datasets["loaded_at"])
    st.caption("The dashboard reads RIPE Atlas Gold Parquet data from Silo. RIPE RIS is not required to open this dashboard.")


# ---------------- Objective 1 ----------------
if page == "Packet Loss Analysis":
    heading("BUSINESS OBJECTIVE 01 | PACKET LOSS ANALYSIS")
    st.write("Measure the number and percentage of lost packets, and identify destinations with the highest packet loss.")

    destinations = sorted(df["_destination"].dropna().astype(str).unique().tolist())
    selected = st.multiselect("Filter destinations", destinations, default=destinations)
    filtered = df[df["_destination"].isin(selected)].copy()

    total_sent = float(filtered["_sent"].sum())
    total_received = float(filtered["_received"].sum())
    if filtered["_lost"].notna().any():
        total_lost = float(filtered["_lost"].fillna(0).sum())
        overall_loss = (total_lost / total_sent * 100) if total_sent > 0 else None
    else:
        total_lost = None
        loss_values = filtered["_loss_pct"].dropna()
        overall_loss = float(loss_values.mean()) if not loss_values.empty else None

    c1, c2, c3, c4 = st.columns(4)
    with c1:
        metric_card("Total packets sent", format_num(total_sent, 0), "Packets transmitted", COLORS["blue"])
    with c2:
        metric_card("Total packets received", format_num(total_received, 0), "Packets received", COLORS["green"])
    with c3:
        metric_card("Total packets lost", format_num(total_lost, 0) if total_lost is not None else "N/A", "Sent minus received", COLORS["red"])
    with c4:
        metric_card("Packet loss percentage", format_num(overall_loss) + ("%" if overall_loss is not None else ""), "Lost packets / sent packets", COLORS["red"])

    heading("PACKET LOSS BY DESTINATION")
    if filtered["_loss_pct"].notna().any():
        by_dest = filtered.groupby("_destination", dropna=False).apply(
            lambda g: pd.Series({
                "Packets sent": g["_sent"].sum(),
                "Packets lost": g["_lost"].sum(min_count=1),
                "Packet loss (%)": (
                    g["_lost"].sum(min_count=1) / g["_sent"].sum() * 100
                    if g["_sent"].sum() > 0 and g["_lost"].notna().any()
                    else g["_loss_pct"].mean()
                ),
            }),
            include_groups=False,
        ).reset_index()
        by_dest = by_dest.sort_values("Packet loss (%)", ascending=False)
        fig = px.bar(
            by_dest.head(15), x="_destination", y="Packet loss (%)",
            hover_data=["Packets sent", "Packets lost"],
            title="Destinations with the highest packet loss",
            labels={"_destination": "Destination"},
            color_discrete_sequence=[COLORS["red"]],
        )
        fig.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", font_color=COLORS["text"])
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(by_dest.rename(columns={"_destination": "Destination"}), use_container_width=True, hide_index=True)
    else:
        st.warning("Packet-loss values are not available in the loaded Gold dataset. Check the Silver input fields packets_sent and packets_received.")

    if filtered["_time"].notna().any() and filtered["_loss_pct"].notna().any():
        heading("PACKET LOSS TREND")
        trend = filtered.dropna(subset=["_time", "_loss_pct"]).groupby(pd.Grouper(key="_time", freq="h")).agg(
            packet_loss_pct=("_loss_pct", "mean")
        ).reset_index()
        fig = px.line(trend, x="_time", y="packet_loss_pct", markers=True, title="Packet loss over time", labels={"_time": "Time (UTC)", "packet_loss_pct": "Packet loss (%)"})
        fig.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", font_color=COLORS["text"])
        st.plotly_chart(fig, use_container_width=True)


# ---------------- Objective 2 ----------------
elif page == "Network Latency Analysis":
    heading("BUSINESS OBJECTIVE 02 | NETWORK LATENCY ANALYSIS")
    st.write("Measure average and maximum response time, and identify destinations with the highest network latency.")

    destinations = sorted(df["_destination"].dropna().astype(str).unique().tolist())
    selected = st.multiselect("Filter destinations", destinations, default=destinations, key="latency_destinations")
    filtered = df[df["_destination"].isin(selected)].copy()

    valid_latency = filtered["_latency"].dropna()
    weighted = filtered.dropna(subset=["_latency", "_valid_count"])
    weighted = weighted[weighted["_valid_count"] > 0]
    average_latency = (
        float((weighted["_latency"] * weighted["_valid_count"]).sum() / weighted["_valid_count"].sum())
        if not weighted.empty and weighted["_valid_count"].sum() > 0
        else (float(valid_latency.mean()) if not valid_latency.empty else None)
    )
    maximum_latency = float(filtered["_max_latency"].max()) if filtered["_max_latency"].notna().any() else None

    c1, c2, c3 = st.columns(3)
    with c1:
        metric_card("Average latency", format_num(average_latency) + (" ms" if average_latency is not None else ""), "Mean observed response time", COLORS["blue"])
    with c2:
        metric_card("Maximum latency", format_num(maximum_latency) + (" ms" if maximum_latency is not None else ""), "Highest observed response time", COLORS["red"])
    with c3:
        metric_card("Destinations analysed", f"{filtered['_destination'].nunique():,}", "Selected destinations", COLORS["green"])

    heading("LATENCY BY DESTINATION")
    if filtered["_latency"].notna().any():
        by_dest = filtered.groupby("_destination").agg(
            average_latency_ms=("_latency", "mean"),
            maximum_latency_ms=("_max_latency", "max"),
        ).reset_index().sort_values("average_latency_ms", ascending=False)
        fig = px.bar(
            by_dest.head(15), x="_destination", y="average_latency_ms",
            title="Destinations with the highest average latency",
            labels={"_destination": "Destination", "average_latency_ms": "Average latency (ms)"},
            color_discrete_sequence=[COLORS["blue"]],
        )
        fig.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", font_color=COLORS["text"])
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(
            by_dest.rename(columns={"_destination": "Destination", "average_latency_ms": "Average latency (ms)", "maximum_latency_ms": "Maximum latency (ms)"}),
            use_container_width=True, hide_index=True,
        )
    else:
        st.warning("Latency values are not available in the loaded Gold dataset. Check the Silver input avg_rtt field.")

    if filtered["_time"].notna().any() and filtered["_latency"].notna().any():
        heading("LATENCY TREND")
        trend = filtered.dropna(subset=["_time", "_latency"]).groupby(pd.Grouper(key="_time", freq="h")).agg(
            average_latency_ms=("_latency", "mean")
        ).reset_index()
        fig = px.line(trend, x="_time", y="average_latency_ms", markers=True, title="Average latency over time", labels={"_time": "Time (UTC)", "average_latency_ms": "Latency (ms)"})
        fig.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", font_color=COLORS["text"])
        st.plotly_chart(fig, use_container_width=True)

st.markdown("---")
st.markdown(
    """
    <div style="text-align:center;padding:12px;color:#71869A;font-size:11px;letter-spacing:1px;line-height:2;">
        INTERNET NERVE · NETWORK PERFORMANCE MONITORING<br>
        APACHE SPARK · POSTGRESQL · SILO OBJECT STORAGE · RIPE ATLAS
    </div>
    """,
    unsafe_allow_html=True,
)
