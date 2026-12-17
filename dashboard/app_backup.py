
import os
import hashlib
import re
import shutil
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from dotenv import load_dotenv
from minio import Minio


# ============================================================
# 1. CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="INTERNET NERVE | Network Intelligence",
    page_icon="🌐",
    layout="wide",
    initial_sidebar_state="expanded"
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")

CACHE_DIR = (
    PROJECT_ROOT / "data" / "dashboard_cache"
)

CACHE_DIR.mkdir(
    parents=True,
    exist_ok=True
)

GOLD_BUCKET = "internet-nerve-gold"
ATLAS_SOURCE_PREFIX = "ripe_atlas/"
RIS_SOURCE_PREFIX = "ripe_ris/"

COLORS = {
    "background": "#080D14",
    "panel": "#101A26",
    "panel_light": "#152333",
    "green": "#35E69A",
    "red": "#FF6378",
    "blue": "#43BDF5",
    "text": "#E7EFF7",
    "muted": "#8CA1B5",
    "border": "#263D50",
    "yellow": "#F5C451"
}


# ============================================================
# 2. CUSTOM CSS
# ============================================================

st.markdown(
    """
<style>
@import url(
'https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap'
);

html, body, [class*="css"] {
    font-family: 'Inter', sans-serif;
}

.stApp {
    background:
        radial-gradient(
            ellipse at 10% 0%,
            #102333 0%,
            transparent 35%
        ),
        radial-gradient(
            ellipse at 95% 10%,
            #10271F 0%,
            transparent 30%
        ),
        #080D14;
    color: #E7EFF7;
}

[data-testid="stSidebar"] {
    background: #0B131D;
    border-right: 1px solid #263D50;
}

[data-testid="stHeader"] {
    background: rgba(8,13,20,0.95);
}

h1, h2, h3 {
    color: #E7EFF7 !important;
    font-weight: 700 !important;
}

p, label, .stMarkdown {
    color: #C4D1DD;
}

.hero {
    background:
        linear-gradient(
            120deg,
            #102333,
            #101A26 60%,
            #10271F
        );
    border: 1px solid #294256;
    border-radius: 18px;
    padding: 28px 30px;
    margin-bottom: 22px;
    box-shadow: 0 8px 35px rgba(0,0,0,0.25);
}

.hero-title {
    font-size: 34px;
    font-weight: 800;
    letter-spacing: 2px;
    color: #F0F7FF;
}

.hero-subtitle {
    color: #43BDF5;
    font-size: 12px;
    letter-spacing: 2px;
    font-weight: 700;
    margin-top: 8px;
}

.hero-description {
    color: #A7B9C9;
    font-size: 13px;
    line-height: 1.8;
    margin-top: 15px;
}

.metric-card {
    background:
        linear-gradient(
            145deg,
            #142333,
            #0E1823
        );
    border: 1px solid #263D50;
    border-radius: 14px;
    padding: 18px 20px;
    min-height: 125px;
}

.metric-label {
    color: #8CA1B5;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 1.2px;
    text-transform: uppercase;
}

.metric-value {
    font-size: 29px;
    font-weight: 800;
    margin-top: 10px;
}

.metric-note {
    color: #8CA1B5;
    font-size: 11px;
    margin-top: 6px;
}

.section-heading {
    font-size: 17px;
    font-weight: 700;
    color: #E7EFF7;
    border-left: 3px solid #35E69A;
    padding-left: 12px;
    margin: 24px 0 14px 0;
}

.status-pill {
    display: inline-block;
    padding: 7px 13px;
    border-radius: 20px;
    background: #103426;
    border: 1px solid #267D59;
    color: #35E69A;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 1px;
}

.info-box {
    background: #101A26;
    border: 1px solid #263D50;
    border-radius: 12px;
    padding: 16px;
    color: #A7B9C9;
    font-size: 12px;
    line-height: 1.7;
}

.stButton > button {
    background: #123D31;
    color: #35E69A;
    border: 1px solid #267D59;
    border-radius: 8px;
    font-weight: 600;
}

.stButton > button:hover {
    background: #1B6048;
    color: white;
    border: 1px solid #35E69A;
}

div[data-baseweb="select"] > div {
    background: #142333;
    border-color: #263D50;
}

div[data-testid="stDataFrame"] {
    border: 1px solid #263D50;
    border-radius: 10px;
}

div[data-testid="stMetric"] {
    background: #101A26;
    border: 1px solid #263D50;
    border-radius: 12px;
    padding: 12px;
}

hr {
    border-color: #263D50;
}
</style>
""",
    unsafe_allow_html=True
)


# ============================================================
# 3. SILO CONNECTION
# ============================================================

@st.cache_resource
def get_silo_client():

    endpoint = os.getenv(
        "SILO_ENDPOINT",
        "localhost:9000"
    )

    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")

    if not access_key or not secret_key:
        raise RuntimeError(
            "SILO credentials missing. Check your .env file."
        )

    return Minio(
        endpoint,
        access_key=access_key,
        secret_key=secret_key,
        secure=False
    )


# ============================================================
# 4. FIND LATEST GOLD RUN
# ============================================================

def get_latest_gold_prefix(source_prefix):

    """
    Find the newest Gold run for one source.

    Expected object layout:
      <source>/run_date=YYYYMMDD_HHMMSS/<dataset>/part-*.parquet
    """

    client = get_silo_client()
    run_prefixes = set()

    for obj in client.list_objects(
        GOLD_BUCKET,
        prefix=source_prefix,
        recursive=True
    ):
        if not obj.object_name.endswith(".parquet"):
            continue

        parts = obj.object_name.split("/")

        if len(parts) < 4:
            continue

        run_folder = parts[1]

        if not run_folder.startswith("run_date="):
            continue

        run_timestamp = run_folder.replace("run_date=", "", 1)

        # Our run timestamps use YYYYMMDD_HHMMSS, so lexical ordering
        # is chronological. Ignore malformed run-folder names.
        if not re.fullmatch(r"\d{8}_\d{6}", run_timestamp):
            continue

        run_prefixes.add("/".join(parts[:2]) + "/")

    if not run_prefixes:
        raise RuntimeError(
            f"No valid Gold Parquet runs found under {source_prefix}"
        )

    latest_prefix = max(run_prefixes)
    print(f"Latest Gold run for {source_prefix}: {latest_prefix}")

    return latest_prefix


# ============================================================
# 5. DOWNLOAD GOLD PARQUET DATA
# ============================================================

def download_parquet_dataset(bucket, prefix, dataset_name):

    client = get_silo_client()

    # Each dataset is isolated locally. Each object filename is also
    # namespaced by a hash of its complete Silo object key.
    local_dir = CACHE_DIR / bucket / dataset_name
    local_dir.mkdir(parents=True, exist_ok=True)

    parquet_objects = [
        obj for obj in client.list_objects(
            bucket,
            prefix=prefix,
            recursive=True
        )
        if obj.object_name.endswith(".parquet")
    ]

    if not parquet_objects:
        st.warning(
            f"No Parquet files found for {dataset_name} under {prefix}"
        )
        return pd.DataFrame()

    frames = []

    for obj in parquet_objects:

        filename = Path(obj.object_name).name
        object_hash = hashlib.sha256(
            obj.object_name.encode("utf-8")
        ).hexdigest()[:16]

        local_path = local_dir / f"{object_hash}_{filename}"

        # Re-download if the local file is missing or its size differs
        # from the object currently stored in Silo.
        if (
            not local_path.exists()
            or local_path.stat().st_size != obj.size
        ):
            if local_path.exists():
                local_path.unlink()

            client.fget_object(
                bucket,
                obj.object_name,
                str(local_path)
            )

        if local_path.stat().st_size != obj.size:
            local_path.unlink(missing_ok=True)
            raise RuntimeError(
                f"Downloaded file size mismatch for {obj.object_name}"
            )

        try:
            frames.append(pd.read_parquet(local_path))
        except Exception as error:
            st.warning(
                f"Could not read {obj.object_name}: {error}"
            )

    if not frames:
        return pd.DataFrame()

    return pd.concat(frames, ignore_index=True)


# ============================================================
# 6. LOAD LATEST GOLD DATASETS
# ============================================================

@st.cache_data(ttl=60, show_spinner=False)
def load_dashboard_data(refresh_key):

    data = {}
    atlas_prefix = get_latest_gold_prefix(ATLAS_SOURCE_PREFIX)
    ris_prefix = get_latest_gold_prefix(RIS_SOURCE_PREFIX)

    atlas_datasets = [
        "disruption_intelligence",
        "connectivity_reliability"
    ]
    ris_datasets = [
        "bgp_hourly_intelligence",
        "prefix_instability",
        "as_path_intelligence",
        "collector_summary"
    ]

    for name in atlas_datasets:
        data[name] = download_parquet_dataset(
            GOLD_BUCKET, atlas_prefix + name + "/", "atlas_" + name
        )

    for name in ris_datasets:
        data[name] = download_parquet_dataset(
            GOLD_BUCKET, ris_prefix + name + "/", "ris_" + name
        )

    data["_metadata"] = {
        "atlas_prefix": atlas_prefix,
        "ris_prefix": ris_prefix,
        "loaded_at": datetime.now(timezone.utc).isoformat()
    }

    return data


# ============================================================
# 6. DATA HELPERS
# ============================================================

def find_column(df, candidates):

    if df is None or df.empty:
        return None

    lower_map = {
        str(column).lower(): column
        for column in df.columns
    }

    for candidate in candidates:

        if candidate in df.columns:
            return candidate

        if candidate.lower() in lower_map:
            return lower_map[candidate.lower()]

    return None


def number_value(
    df,
    candidates,
    aggregation="sum"
):

    column = find_column(
        df,
        candidates
    )

    if column is None or df.empty:
        return None

    values = pd.to_numeric(
        df[column],
        errors="coerce"
    ).dropna()

    if values.empty:
        return None

    if aggregation == "mean":
        return float(values.mean())

    if aggregation == "max":
        return float(values.max())

    if aggregation == "first":
        return float(values.iloc[0])

    return float(values.sum())


def format_number(value, decimals=0):

    if value is None:
        return "N/A"

    if decimals:
        return f"{value:,.{decimals}f}"

    return f"{value:,.0f}"


def metric_card(
    label,
    value,
    note,
    accent
):

    st.markdown(
        f"""
<div class="metric-card"
     style="border-top:3px solid {accent};">
    <div class="metric-label">{label}</div>
    <div class="metric-value"
         style="color:{accent};">{value}</div>
    <div class="metric-note">{note}</div>
</div>
""",
        unsafe_allow_html=True
    )


def section_heading(text):

    st.markdown(
        f'<div class="section-heading">{text}</div>',
        unsafe_allow_html=True
    )


def empty_message(name):

    st.info(
        f"No data available for **{name}**. "
        "Check the Gold bucket and object prefix."
    )


def chart_layout(fig, height=350):

    fig.update_layout(
        height=height,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(
            color=COLORS["text"],
            family="Inter"
        ),
        margin=dict(
            l=25,
            r=20,
            t=50,
            b=30
        ),
        legend=dict(
            bgcolor="rgba(0,0,0,0)"
        ),
        xaxis=dict(
            gridcolor="#26384A",
            zerolinecolor="#26384A"
        ),
        yaxis=dict(
            gridcolor="#26384A",
            zerolinecolor="#26384A"
        )
    )

    return fig


def show_dataframe(
    df,
    max_rows=20
):

    if df is None or df.empty:

        st.info("No records available.")

        return

    st.dataframe(
        df.head(max_rows),
        use_container_width=True,
        hide_index=True
    )


def safe_metric(
    df,
    candidates,
    aggregation="mean",
    suffix=""
):

    value = number_value(
        df,
        candidates,
        aggregation
    )

    if value is None:
        return "N/A"

    return format_number(value, 2) + suffix


# ============================================================
# 7. SIDEBAR
# ============================================================

with st.sidebar:

    st.markdown(
        """
<div style="padding:12px 0 22px 0;">
    <div style="
        font-size:27px;
        font-weight:800;
        color:#E7EFF7;
        letter-spacing:2px;">
        🌐 NERVE
    </div>
    <div style="
        font-size:10px;
        color:#43BDF5;
        letter-spacing:2px;">
        NETWORK INTELLIGENCE
    </div>
</div>
""",
        unsafe_allow_html=True
    )

    st.markdown("---")

    page = st.radio(
        "NAVIGATION",
        [
            "Command Center",
            "Internet Disruptions",
            "BGP Intelligence",
            "Data Observatory"
        ]
    )

    st.markdown("---")

    st.markdown("**DATA SOURCES**")

    st.markdown(
        """
<div class="info-box">
    <span style="color:#35E69A;">●</span>
    RIPE Atlas<br><br>
    <span style="color:#43BDF5;">●</span>
    RIPE RIS<br><br>
    <span style="color:#35E69A;">●</span>
    Silo Object Storage
</div>
""",
        unsafe_allow_html=True
    )

    st.markdown("---")

    refresh = st.button(
        "↻ REFRESH DATA",
        use_container_width=True
    )

    st.caption(
        "INTERNET NERVE | Network Intelligence Platform"
    )


# ============================================================
# 8. LOAD DATA
# ============================================================

if refresh:
    # Clear Streamlit's in-memory data cache.
    st.cache_data.clear()

    # Clear downloaded Parquet copies so the next load fetches the
    # currently published objects from Silo again.
    if CACHE_DIR.exists():
        shutil.rmtree(CACHE_DIR)

    CACHE_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

refresh_key = (
    datetime.now().timestamp()
    if refresh else 0
)

with st.spinner(
    "Connecting to Silo and loading Gold intelligence..."
):

    try:

        datasets = load_dashboard_data(
            refresh_key
        )

    except Exception as error:

        st.error(
            f"Unable to load dashboard data: {error}"
        )

        st.info(
            "Check that Docker, Silo and your .env credentials are working."
        )

        st.stop()


atlas_disruption = datasets.get(
    "disruption_intelligence",
    pd.DataFrame()
)

atlas_reliability = datasets.get(
    "connectivity_reliability",
    pd.DataFrame()
)

bgp_hourly = datasets.get(
    "bgp_hourly_intelligence",
    pd.DataFrame()
)

prefix_data = datasets.get(
    "prefix_instability",
    pd.DataFrame()
)

as_path_data = datasets.get(
    "as_path_intelligence",
    pd.DataFrame()
)

collector_data = datasets.get(
    "collector_summary",
    pd.DataFrame()
)


# ============================================================
# SHOW DATA PIPELINE INFORMATION
# ============================================================

metadata = datasets.get("_metadata", {})

with st.expander("DATA PIPELINE INFORMATION"):
    st.write("**Latest Atlas Gold run:**", metadata.get("atlas_prefix", "Unavailable"))
    st.write("**Latest RIS Gold run:**", metadata.get("ris_prefix", "Unavailable"))
    st.write("**Dashboard data loaded at (UTC):**", metadata.get("loaded_at", "Unavailable"))
    st.caption(
        "The dashboard checks the latest Gold run whenever its data cache "
        "expires (60 seconds) or you press REFRESH DATA."
    )
    st.markdown("### Dataset record counts")

    for dataset_name in [
        "disruption_intelligence", "connectivity_reliability",
        "bgp_hourly_intelligence", "prefix_instability",
        "as_path_intelligence", "collector_summary"
    ]:
        dataset = datasets.get(dataset_name, pd.DataFrame())
        st.write(f"**{dataset_name}:** {len(dataset):,} records")


# ============================================================
# 9. HERO HEADER
# ============================================================

st.markdown(
    """
<div class="hero">
    <div class="hero-title">
        INTERNET NERVE
    </div>
    <div class="hero-subtitle">
        GLOBAL INTERNET FAILURE PREDICTION &
        NETWORK INTELLIGENCE PLATFORM
    </div>
    <div class="hero-description">
        Unified intelligence from RIPE Atlas network
        measurements and RIPE RIS BGP routing events.
        Monitor connectivity, routing activity and
        network performance through one platform.
    </div>
</div>
""",
    unsafe_allow_html=True
)

col_status, col_time = st.columns([3, 1])

with col_status:

    st.markdown(
        '<span class="status-pill">● GOLD DATA LAYER CONNECTED</span>',
        unsafe_allow_html=True
    )

with col_time:

    st.caption(
        "Dashboard time: "
        + datetime.now().strftime(
            "%d %b %Y | %H:%M:%S"
        )
    )


# ============================================================
# 10. COMMAND CENTER
# ============================================================

if page == "Command Center":

    section_heading(
        "GLOBAL NETWORK OVERVIEW"
    )

    total_bgp = number_value(
        bgp_hourly,
        ["total_bgp_events"],
        "sum"
    )

    announcements = number_value(
        bgp_hourly,
        ["announcement_count"],
        "sum"
    )

    withdrawals = number_value(
        bgp_hourly,
        ["withdrawal_count"],
        "sum"
    )

    # Atlas latency candidates
    latency_candidates = [
        "avg_latency",
        "average_latency",
        "avg_rtt",
        "average_rtt",
        "mean_latency",
        "average_latency_ms",
        "avg_latency_ms",
        "avg_rtt_ms",
        "mean_rtt",
        "mean_rtt_ms"
    ]

    # Atlas packet-loss candidates
    loss_candidates = [
        "packet_loss_percentage",
        "avg_packet_loss",
        "average_packet_loss",
        "avg_packet_loss_percentage",
        "packet_loss_percent",
        "average_packet_loss_percentage",
        "mean_packet_loss",
        "avg_packet_loss_percent"
    ]

    latency = number_value(
        atlas_disruption,
        latency_candidates,
        "mean"
    )

    packet_loss = number_value(
        atlas_disruption,
        loss_candidates,
        "mean"
    )

    c1, c2, c3, c4, c5 = st.columns(5)

    with c1:

        metric_card(
            "Average latency",
            safe_metric(
                atlas_disruption,
                latency_candidates,
                "mean",
                " ms"
            ),
            "RIPE Atlas Gold",
            COLORS["blue"]
        )

    with c2:

        metric_card(
            "Packet loss",
            safe_metric(
                atlas_disruption,
                loss_candidates,
                "mean",
                " %"
            ),
            "RIPE Atlas Gold",
            COLORS["red"]
        )

    with c3:

        metric_card(
            "BGP events",
            format_number(total_bgp),
            "RIPE RIS Gold",
            COLORS["green"]
        )

    with c4:

        metric_card(
            "Announcements",
            format_number(announcements),
            "BGP route announcements",
            COLORS["blue"]
        )

    with c5:

        metric_card(
            "Withdrawals",
            format_number(withdrawals),
            "BGP route withdrawals",
            COLORS["red"]
        )

    section_heading("NETWORK ACTIVITY")

    left, right = st.columns(2)

    with left:

        st.markdown(
            "**BGP announcements vs withdrawals**"
        )

        if (
            announcements is not None
            and withdrawals is not None
        ):

            fig = go.Figure()

            fig.add_trace(
                go.Bar(
                    x=["Announcements"],
                    y=[announcements],
                    marker_color=COLORS["green"],
                    name="Announcements"
                )
            )

            fig.add_trace(
                go.Bar(
                    x=["Withdrawals"],
                    y=[withdrawals],
                    marker_color=COLORS["red"],
                    name="Withdrawals"
                )
            )

            fig.update_layout(
                barmode="group",
                yaxis_title="Number of events"
            )

            st.plotly_chart(
                chart_layout(fig),
                use_container_width=True
            )

        else:

            empty_message(
                "BGP hourly intelligence"
            )

    with right:

        st.markdown(
            "**Internet connectivity reliability**"
        )

        if not atlas_reliability.empty:

            metric_col = find_column(
                atlas_reliability,
                [
                    "reliability_percentage",
                    "connectivity_percentage",
                    "success_percentage",
                    "success_rate"
                ]
            )

            label_col = find_column(
                atlas_reliability,
                [
                    "destination_name",
                    "destination",
                    "measurement_name",
                    "measurement_id"
                ]
            )

            if metric_col and label_col:

                chart_df = atlas_reliability[
                    [label_col, metric_col]
                ].copy()

                chart_df[metric_col] = pd.to_numeric(
                    chart_df[metric_col],
                    errors="coerce"
                )

                fig = px.bar(
                    chart_df,
                    x=label_col,
                    y=metric_col,
                    color_discrete_sequence=[
                        COLORS["green"]
                    ],
                    labels={
                        metric_col: "Reliability",
                        label_col: "Destination"
                    },
                    title="Connectivity reliability"
                )

                st.plotly_chart(
                    chart_layout(fig),
                    use_container_width=True
                )

            else:

                st.caption(
                    "Reliability percentage is not present "
                    "in the current Gold schema. Showing available "
                    "connectivity records instead."
                )

                show_dataframe(
                    atlas_reliability
                )

        else:

            empty_message(
                "Atlas connectivity reliability"
            )

    section_heading(
        "DATA SOURCE SUMMARY"
    )

    summary = pd.DataFrame(
        [
            {
                "Data source": "RIPE Atlas",
                "Business objective": "Internet Disruption Intelligence",
                "Gold records": len(atlas_disruption),
                "Status": (
                    "Available"
                    if not atlas_disruption.empty
                    else "Unavailable"
                )
            },
            {
                "Data source": "RIPE RIS",
                "Business objective": "BGP Routing Intelligence",
                "Gold records": int(total_bgp or 0),
                "Status": (
                    "Available"
                    if not bgp_hourly.empty
                    else "Unavailable"
                )
            }
        ]
    )

    show_dataframe(summary)


# ============================================================
# 11. INTERNET DISRUPTION INTELLIGENCE
# ============================================================

elif page == "Internet Disruptions":

    section_heading(
        "BUSINESS OBJECTIVE 01 | INTERNET DISRUPTION INTELLIGENCE"
    )

    st.markdown(
        """
Analyze network connectivity using RIPE Atlas measurements.
Monitor latency, packet loss and connectivity performance.
"""
    )

    if atlas_disruption.empty:

        empty_message(
            "RIPE Atlas disruption intelligence"
        )

    else:

        st.markdown(
            "**Measurement filters**"
        )

        destination_col = find_column(
            atlas_disruption,
            [
                "destination_name",
                "destination",
                "measurement_name",
                "destination_ip"
            ]
        )

        filtered = atlas_disruption.copy()

        if destination_col:

            destinations = sorted(
                filtered[destination_col]
                .dropna()
                .astype(str)
                .unique()
                .tolist()
            )

            selected = st.multiselect(
                "Select destination",
                destinations,
                default=destinations
            )

            filtered = filtered[
                filtered[destination_col]
                .astype(str)
                .isin(selected)
            ]

        latency_col = find_column(
            filtered,
            latency_candidates
        )

        loss_col = find_column(
            filtered,
            loss_candidates
        )

        failure_col = find_column(
            filtered,
            [
                "failed_count",
                "failure_count",
                "connectivity_failures",
                "failed_measurements",
                "failure_events"
            ]
        )

        a, b, c = st.columns(3)

        with a:

            metric_card(
                "Average latency",
                safe_metric(
                    filtered,
                    latency_candidates,
                    "mean",
                    " ms"
                ),
                "Average observed latency",
                COLORS["blue"]
            )

        with b:

            metric_card(
                "Average packet loss",
                safe_metric(
                    filtered,
                    loss_candidates,
                    "mean",
                    " %"
                ),
                "Average observed packet loss",
                COLORS["red"]
            )

        with c:

            metric_card(
                "Connectivity failures",
                format_number(
                    number_value(
                        filtered,
                        [
                            failure_col
                        ] if failure_col else [],
                        "sum"
                    )
                ),
                "Available failure count",
                COLORS["green"]
            )

        section_heading(
            "NETWORK PERFORMANCE"
        )

        if latency_col:

            chart_df = filtered.copy()

            time_col = find_column(
                chart_df,
                [
                    "event_hour",
                    "measurement_hour",
                    "hour",
                    "measurement_time_utc",
                    "timestamp",
                    "measurement_time"
                ]
            )

            x_axis = (
                time_col
                or destination_col
            )

            if x_axis:

                chart_df[latency_col] = pd.to_numeric(
                    chart_df[latency_col],
                    errors="coerce"
                )

                fig = px.line(
                    chart_df,
                    x=x_axis,
                    y=latency_col,
                    markers=True,
                    color_discrete_sequence=[
                        COLORS["blue"]
                    ],
                    title="Network latency"
                )

                fig.update_yaxes(
                    title="Latency (ms)"
                )

                st.plotly_chart(
                    chart_layout(fig),
                    use_container_width=True
                )

            else:

                st.info(
                    "No time or destination column "
                    "is available for the latency chart."
                )

        else:

            st.info(
                "No recognized latency column was found. "
                "Use Data Observatory to inspect the actual schema."
            )

        if loss_col and destination_col:

            loss_df = filtered.copy()

            loss_df[loss_col] = pd.to_numeric(
                loss_df[loss_col],
                errors="coerce"
            )

            fig = px.bar(
                loss_df,
                x=destination_col,
                y=loss_col,
                color_discrete_sequence=[
                    COLORS["red"]
                ],
                title="Packet loss by destination"
            )

            fig.update_yaxes(
                title="Packet loss (%)"
            )

            st.plotly_chart(
                chart_layout(fig),
                use_container_width=True
            )

        section_heading(
            "CONNECTIVITY DATA"
        )

        show_dataframe(filtered)


# ============================================================
# 12. BGP ROUTING INTELLIGENCE
# ============================================================

elif page == "BGP Intelligence":

    section_heading(
        "BUSINESS OBJECTIVE 02 | BGP ROUTING INTELLIGENCE"
    )

    st.markdown(
        """
Analyze BGP announcements, withdrawals, prefix activity,
AS path characteristics and collector observations
from RIPE RIS.
"""
    )

    if (
        bgp_hourly.empty
        and prefix_data.empty
    ):

        empty_message(
            "RIPE RIS Gold datasets"
        )

    else:

        announcements = number_value(
            bgp_hourly,
            ["announcement_count"],
            "sum"
        )

        withdrawals = number_value(
            bgp_hourly,
            ["withdrawal_count"],
            "sum"
        )

        average_path = number_value(
            as_path_data,
            ["average_as_path_length"],
            "mean"
        )

        c1, c2, c3, c4 = st.columns(4)

        with c1:

            metric_card(
                "Announcements",
                format_number(announcements),
                "Route announcements",
                COLORS["green"]
            )

        with c2:

            metric_card(
                "Withdrawals",
                format_number(withdrawals),
                "Route withdrawals",
                COLORS["red"]
            )

        with c3:

            metric_card(
                "Prefix groups",
                format_number(len(prefix_data)),
                "Distinct prefix groups",
                COLORS["blue"]
            )

        with c4:

            metric_card(
                "Average AS path",
                format_number(average_path, 2),
                "Available origin AS records",
                COLORS["yellow"]
            )

        section_heading(
            "BGP EVENT DISTRIBUTION"
        )

        if (
            announcements is not None
            and withdrawals is not None
        ):

            fig = go.Figure(
                data=[
                    go.Pie(
                        labels=[
                            "Announcements",
                            "Withdrawals"
                        ],
                        values=[
                            announcements,
                            withdrawals
                        ],
                        hole=0.68,
                        marker=dict(
                            colors=[
                                COLORS["green"],
                                COLORS["red"]
                            ],
                            line=dict(
                                color=COLORS["background"],
                                width=3
                            )
                        ),
                        textinfo="label+percent"
                    )
                ]
            )

            fig.update_layout(
                title="Routing event composition"
            )

            st.plotly_chart(
                chart_layout(fig),
                use_container_width=True
            )

        section_heading(
            "PREFIX ACTIVITY"
        )

        if not prefix_data.empty:

            total_col = find_column(
                prefix_data,
                [
                    "total_routing_events",
                    "total_events"
                ]
            )

            prefix_col = find_column(
                prefix_data,
                ["prefix"]
            )

            if total_col and prefix_col:

                top_prefixes = prefix_data.copy()

                top_prefixes[total_col] = pd.to_numeric(
                    top_prefixes[total_col],
                    errors="coerce"
                )

                top_prefixes = top_prefixes.nlargest(
                    15,
                    total_col
                )

                fig = px.bar(
                    top_prefixes,
                    x=total_col,
                    y=prefix_col,
                    orientation="h",
                    color=total_col,
                    color_continuous_scale=[
                        "#123A58",
                        "#258DCC",
                        "#43BDF5"
                    ],
                    title=(
                        "Top 15 prefixes by observed routing events"
                    )
                )

                fig.update_layout(
                    yaxis=dict(
                        categoryorder="total ascending"
                    )
                )

                st.plotly_chart(
                    chart_layout(fig, 500),
                    use_container_width=True
                )

            withdrawal_col = find_column(
                prefix_data,
                [
                    "withdrawal_percentage"
                ]
            )

            if withdrawal_col and prefix_col:

                st.markdown(
                    "**Prefixes with the highest withdrawal percentage**"
                )

                withdrawal_view = prefix_data.copy()

                withdrawal_view[withdrawal_col] = pd.to_numeric(
                    withdrawal_view[withdrawal_col],
                    errors="coerce"
                )

                withdrawal_view = withdrawal_view.nlargest(
                    15,
                    withdrawal_col
                )

                columns_to_show = [
                    prefix_col,
                    withdrawal_col
                ]

                if total_col:
                    columns_to_show.append(total_col)

                show_dataframe(
                    withdrawal_view[
                        columns_to_show
                    ]
                )

        section_heading(
            "AS PATH INTELLIGENCE"
        )

        if not as_path_data.empty:

            origin_col = find_column(
                as_path_data,
                ["origin_as"]
            )

            events_col = find_column(
                as_path_data,
                ["total_routing_events"]
            )

            if origin_col and events_col:

                as_view = as_path_data.copy()

                as_view[events_col] = pd.to_numeric(
                    as_view[events_col],
                    errors="coerce"
                )

                top_as = as_view.nlargest(
                    15,
                    events_col
                )

                fig = px.bar(
                    top_as,
                    x=origin_col,
                    y=events_col,
                    color_discrete_sequence=[
                        COLORS["blue"]
                    ],
                    title=(
                        "Top origin AS numbers by routing events"
                    )
                )

                st.plotly_chart(
                    chart_layout(fig),
                    use_container_width=True
                )

            show_dataframe(
                as_path_data
            )

        section_heading(
            "COLLECTOR SUMMARY"
        )

        show_dataframe(
            collector_data
        )

        st.markdown(
            """
<div class="info-box">
    <b style="color:#F5C451;">INTERPRETATION NOTE</b><br><br>
    High routing activity or withdrawals are indicators
    for investigation. They do not independently prove
    a network outage, malicious routing or a security attack.
</div>
""",
            unsafe_allow_html=True
        )


# ============================================================
# 13. DATA OBSERVATORY
# ============================================================

elif page == "Data Observatory":

    section_heading(
        "DATA OBSERVATORY"
    )

    st.markdown(
        """
Inspect the actual Gold datasets loaded from Silo.
Use this section to verify columns and investigate missing metrics.
"""
    )

    observatory = {

        "Atlas | Disruption Intelligence":
            atlas_disruption,

        "Atlas | Connectivity Reliability":
            atlas_reliability,

        "RIS | BGP Hourly Intelligence":
            bgp_hourly,

        "RIS | Prefix Instability":
            prefix_data,

        "RIS | AS Path Intelligence":
            as_path_data,

        "RIS | Collector Summary":
            collector_data

    }

    for name, df in observatory.items():

        with st.expander(
            f"{name} — {len(df):,} records"
        ):

            if df.empty:

                st.warning(
                    "No records loaded for this dataset."
                )

            else:

                st.write(
                    f"Rows: {len(df):,} | "
                    f"Columns: {len(df.columns)}"
                )

                st.markdown(
                    "**ACTUAL DATASET COLUMNS**"
                )

                st.code(
                    "\n".join(
                        str(column)
                        for column in df.columns
                    ),
                    language="text"
                )

                st.markdown(
                    "**DATA PREVIEW**"
                )

                show_dataframe(
                    df,
                    max_rows=20
                )

                csv = df.to_csv(
                    index=False
                ).encode("utf-8")

                st.download_button(
                    label=f"Download {name} CSV",
                    data=csv,
                    file_name=(
                        name.lower()
                        .replace(" | ", "_")
                        .replace(" ", "_")
                        + ".csv"
                    ),
                    mime="text/csv",
                    key="download_" + name
                )


# ============================================================
# 14. FOOTER
# ============================================================

st.markdown("---")

st.markdown(
    """
<div style="
    text-align:center;
    padding:15px;
    color:#71869A;
    font-size:11px;
    letter-spacing:1px;
    line-height:2;">
    INTERNET NERVE · GLOBAL NETWORK INTELLIGENCE PLATFORM<br>
    POWERED BY APACHE SPARK · POSTGRESQL · SILO · RIPE ATLAS · RIPE RIS
</div>
""",
    unsafe_allow_html=True
)
