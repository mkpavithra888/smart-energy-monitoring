import streamlit as st
import pandas as pd
import pyarrow.parquet as pq
import glob
import plotly.express as px


# --------------------------------------------------
# Page configuration
# --------------------------------------------------

st.set_page_config(
    page_title="Smart Energy Monitoring",
    page_icon="⚡",
    layout="wide"
)


# --------------------------------------------------
# Header
# --------------------------------------------------

st.title("⚡ Smart Energy Monitoring Dashboard")

st.markdown(
    "Real-time household energy monitoring using "
    "Kafka and Spark Structured Streaming."
)


# --------------------------------------------------
# Refresh controls
# --------------------------------------------------

col_refresh, col_info = st.columns([1, 5])

with col_refresh:
    if st.button("🔄 Refresh Data"):
        st.cache_data.clear()
        st.rerun()

with col_info:
    st.caption(
        "Data source: Kafka → Spark Structured Streaming → Parquet"
    )


# --------------------------------------------------
# Load processed streaming data
# --------------------------------------------------

@st.cache_data
def load_data():

    files = glob.glob(
        "output/energy_processed/*.parquet"
    )

    if not files:
        return pd.DataFrame()

    tables = [
        pq.read_table(file)
        for file in files
    ]

    df = pd.concat(
        [table.to_pandas() for table in tables],
        ignore_index=True
    )

    # Convert timestamp
    df["timestamp"] = pd.to_datetime(
        df["timestamp"],
        errors="coerce"
    )

    # Remove invalid timestamps
    df = df.dropna(
        subset=["timestamp"]
    )

    # Remove duplicate records
    df = df.drop_duplicates(
        subset=["timestamp"]
    )

    # Sort chronologically
    df = df.sort_values(
        "timestamp"
    )

    return df


df = load_data()


# --------------------------------------------------
# Check data
# --------------------------------------------------

if df.empty:

    st.warning(
        "No processed energy data found."
    )

    st.stop()


# --------------------------------------------------
# KPI calculations
# --------------------------------------------------

total_records = len(df)

avg_power = df[
    "global_active_power"
].mean()

max_power = df[
    "global_active_power"
].max()

total_energy = df[
    "energy_consumption"
].sum()

anomaly_count = (
    df["anomaly"]
    .eq("HIGH_POWER")
    .sum()
)


# --------------------------------------------------
# KPI cards
# --------------------------------------------------

col1, col2, col3, col4, col5 = st.columns(5)

with col1:
    st.metric(
        "Total Records",
        f"{total_records:,}"
    )

with col2:
    st.metric(
        "Average Power",
        f"{avg_power:.2f} kW"
    )

with col3:
    st.metric(
        "Maximum Power",
        f"{max_power:.2f} kW"
    )

with col4:
    st.metric(
        "Total Energy",
        f"{total_energy:.2f} kWh"
    )

with col5:
    st.metric(
        "High Power Anomalies",
        f"{anomaly_count:,}"
    )


# --------------------------------------------------
# Peak / Off-Peak summary
# --------------------------------------------------

st.subheader("🕐 Peak vs Off-Peak Analysis")

peak_df = (
    df.groupby("peak_hour", as_index=False)
    .agg(
        total_energy=("energy_consumption", "sum"),
        average_power=("global_active_power", "mean"),
        records=("timestamp", "count")
    )
)

peak_df["total_energy"] = peak_df[
    "total_energy"
].round(2)

peak_df["average_power"] = peak_df[
    "average_power"
].round(2)


col1, col2 = st.columns(2)


with col1:

    fig_peak_energy = px.bar(
        peak_df,
        x="peak_hour",
        y="total_energy",
        title="Energy Consumption: Peak vs Off-Peak",
        labels={
            "peak_hour": "Period",
            "total_energy": "Energy (kWh)"
        },
        text_auto=".2f"
    )

    st.plotly_chart(
        fig_peak_energy,
        use_container_width=True
    )


with col2:

    fig_peak_power = px.bar(
        peak_df,
        x="peak_hour",
        y="average_power",
        title="Average Power: Peak vs Off-Peak",
        labels={
            "peak_hour": "Period",
            "average_power": "Average Power (kW)"
        },
        text_auto=".2f"
    )

    st.plotly_chart(
        fig_peak_power,
        use_container_width=True
    )


# --------------------------------------------------
# Energy consumption trend
# --------------------------------------------------

st.subheader("⚡ Energy Consumption Trend")

fig_energy = px.line(
    df,
    x="timestamp",
    y="energy_consumption",
    title="Energy Consumption Over Time",
    labels={
        "timestamp": "Time",
        "energy_consumption": "Energy Consumption (kWh)"
    }
)

st.plotly_chart(
    fig_energy,
    use_container_width=True
)


# --------------------------------------------------
# Power consumption chart
# --------------------------------------------------

st.subheader("📈 Power Consumption")

fig_power = px.line(
    df,
    x="timestamp",
    y="global_active_power",
    title="Global Active Power",
    labels={
        "timestamp": "Time",
        "global_active_power": "Power (kW)"
    }
)

st.plotly_chart(
    fig_power,
    use_container_width=True
)


# --------------------------------------------------
# Anomaly distribution + Voltage
# --------------------------------------------------

col1, col2 = st.columns(2)


with col1:

    st.subheader("🚨 Anomaly Distribution")

    anomaly_counts = (
        df["anomaly"]
        .value_counts()
        .reset_index()
    )

    anomaly_counts.columns = [
        "anomaly",
        "count"
    ]

    fig_anomaly = px.pie(
        anomaly_counts,
        names="anomaly",
        values="count",
        title="Normal vs High Power"
    )

    st.plotly_chart(
        fig_anomaly,
        use_container_width=True
    )


with col2:

    st.subheader("⚡ Voltage")

    fig_voltage = px.line(
        df,
        x="timestamp",
        y="voltage",
        title="Voltage Over Time",
        labels={
            "timestamp": "Time",
            "voltage": "Voltage (V)"
        }
    )

    st.plotly_chart(
        fig_voltage,
        use_container_width=True
    )


# --------------------------------------------------
# Current
# --------------------------------------------------

st.subheader("🔌 Global Current")

fig_current = px.line(
    df,
    x="timestamp",
    y="global_intensity",
    title="Current Over Time",
    labels={
        "timestamp": "Time",
        "global_intensity": "Current (A)"
    }
)

st.plotly_chart(
    fig_current,
    use_container_width=True
)


# --------------------------------------------------
# High-power readings
# --------------------------------------------------

st.subheader("🚨 High Power Readings")

anomalies = df[
    df["anomaly"] == "HIGH_POWER"
].copy()


if anomalies.empty:

    st.success(
        "No high-power anomalies detected."
    )

else:

    st.dataframe(
        anomalies[
            [
                "timestamp",
                "global_active_power",
                "energy_consumption",
                "voltage",
                "global_intensity",
                "hour",
                "peak_hour",
                "anomaly"
            ]
        ].sort_values(
            "timestamp",
            ascending=False
        ),
        use_container_width=True
    )


# --------------------------------------------------
# Peak / Off-Peak detailed table
# --------------------------------------------------

with st.expander("🕐 View Peak / Off-Peak Summary"):

    st.dataframe(
        peak_df,
        use_container_width=True
    )


# --------------------------------------------------
# Raw processed data
# --------------------------------------------------

with st.expander("📋 View Processed Streaming Data"):

    st.dataframe(
        df,
        use_container_width=True
    )


# --------------------------------------------------
# Footer
# --------------------------------------------------

st.markdown("---")

st.caption(
    "Smart Energy Monitoring | "
    "Apache Kafka + Apache Spark Structured Streaming + Streamlit"
)
