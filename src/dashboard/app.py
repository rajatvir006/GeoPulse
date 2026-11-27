"""GeoPulse Streamlit Analytical Dashboard reading from the Gold Star Schema layer."""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

# Ensure project root is importable when launched via `streamlit run src/dashboard/app.py`
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.database.load_data import DEFAULT_DB_PATH, load_landing_zone_to_db
from src.ingestion.ingest import run_ingestion
from src.processing.bronze import run_bronze_local
from src.processing.gold import GOLD_DIR, run_gold_local
from src.processing.silver import run_silver_local

st.set_page_config(
    page_title="GeoPulse — Earthquake & Weather Intelligence",
    page_icon="🌍",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.cache_data(ttl=300)
def load_gold_star_schema() -> pd.DataFrame:
    """Load joined Star Schema dataset from Gold Parquet files or SQLite Gold tables."""
    fact_parquet = GOLD_DIR / "FactEarthquakeWeather.parquet"
    loc_parquet = GOLD_DIR / "DimLocation.parquet"
    date_parquet = GOLD_DIR / "DimDate.parquet"
    time_parquet = GOLD_DIR / "DimTime.parquet"
    mag_parquet = GOLD_DIR / "DimMagnitude.parquet"
    wx_parquet = GOLD_DIR / "DimWeather.parquet"

    if fact_parquet.exists() and loc_parquet.exists() and mag_parquet.exists() and wx_parquet.exists():
        fact = pd.read_parquet(fact_parquet)
        dim_loc = pd.read_parquet(loc_parquet)
        dim_date = pd.read_parquet(date_parquet)
        dim_time = pd.read_parquet(time_parquet)
        dim_mag = pd.read_parquet(mag_parquet)
        dim_wx = pd.read_parquet(wx_parquet)

        df = (
            fact.merge(
                dim_loc[["location_sk", "latitude", "longitude", "place_description", "region"]],
                on="location_sk",
                how="left",
            )
            .merge(dim_date[["date_sk", "full_date", "day_name", "is_weekend"]], on="date_sk", how="left")
            .merge(dim_time[["time_sk", "hour_24", "time_of_day_bucket"]], on="time_sk", how="left")
            .merge(dim_mag[["magnitude_sk", "magnitude_category", "severity_description"]], on="magnitude_sk", how="left")
            .merge(
                dim_wx[["weather_sk", "weather_condition", "temperature_band", "wind_category", "humidity_band"]],
                on="weather_sk",
                how="left",
            )
        )
    elif DEFAULT_DB_PATH.exists():
        conn = sqlite3.connect(str(DEFAULT_DB_PATH))
        query = """
            SELECT
                f.*,
                dl.latitude,
                dl.longitude,
                dl.place_description,
                dl.region,
                dd.full_date,
                dd.day_name,
                dd.is_weekend,
                dt.hour_24,
                dt.time_of_day_bucket,
                dm.magnitude_category,
                dm.severity_description,
                dw.weather_condition,
                dw.temperature_band,
                dw.wind_category,
                dw.humidity_band
            FROM FactEarthquakeWeather f
            JOIN DimLocation dl ON f.location_sk = dl.location_sk
            JOIN DimDate dd ON f.date_sk = dd.date_sk
            JOIN DimTime dt ON f.time_sk = dt.time_sk
            JOIN DimMagnitude dm ON f.magnitude_sk = dm.magnitude_sk
            JOIN DimWeather dw ON f.weather_sk = dw.weather_sk
        """
        df = pd.read_sql_query(query, conn)
        conn.close()
    else:
        return pd.DataFrame()

    df["event_dt"] = pd.to_datetime(df["event_timestamp_utc"], utc=True, errors="coerce")
    df["region"] = df["region"].fillna("Unknown")
    df["weather_condition"] = df["weather_condition"].fillna("Unknown")
    df["magnitude_category"] = df["magnitude_category"].fillna("Unknown")
    return df


def refresh_live_pipeline() -> None:
    """Trigger live USGS + Open-Meteo ingestion and rebuild Bronze, Silver, Gold, and 3NF layers."""
    with st.spinner("Fetching live USGS earthquakes & Open-Meteo weather and rebuilding Gold layer..."):
        run_ingestion()
        run_bronze_local()
        run_silver_local()
        run_gold_local()
        load_landing_zone_to_db()
    load_gold_star_schema.clear()


def main() -> None:
    st.title("🌍 GeoPulse — Earthquake & Weather Intelligence")
    st.caption(
        "Real-time USGS seismic activity enriched with Open-Meteo surface weather conditions "
        "from the Gold Star Schema layer. *Note: Weather metrics provide situational context for "
        "response operations; weather does not cause earthquakes.*"
    )

    with st.sidebar:
        st.header("Pipeline Controls")
        if st.button("🔄 Refresh Live Data", width="stretch", type="primary"):
            try:
                refresh_live_pipeline()
                st.success("Live data refreshed and Gold layer rebuilt.")
                st.rerun()
            except Exception as exc:
                st.error(f"Refresh failed: {exc}")

        st.divider()

    df = load_gold_star_schema()
    if df.empty:
        st.warning(
            "No Gold layer data found yet. Click **Refresh Live Data** in the sidebar "
            "or run `python -m src.ingestion.ingest` followed by the Bronze/Silver/Gold scripts."
        )
        return

    with st.sidebar:
        st.header("Filters")

        valid_dates = df["event_dt"].dropna().dt.date
        min_date, max_date = valid_dates.min(), valid_dates.max()
        selected_dates = st.date_input(
            "Date Range (UTC)",
            value=(min_date, max_date),
            min_value=min_date,
            max_value=max_date,
        )

        mag_series = df["magnitude"].dropna()
        mag_min = float(mag_series.min()) if not mag_series.empty else -1.0
        mag_max = float(mag_series.max()) if not mag_series.empty else 8.0
        if mag_min == mag_max:
            mag_max = mag_min + 0.1
        mag_range = st.slider(
            "Magnitude Range",
            min_value=round(mag_min, 1),
            max_value=round(mag_max, 1),
            value=(round(mag_min, 1), round(mag_max, 1)),
            step=0.1,
        )

        all_regions = sorted(df["region"].unique().tolist())
        selected_regions = st.multiselect(
            "Regions / Locations",
            options=all_regions,
            default=[],
            placeholder="All regions",
        )

        tsunami_only = st.checkbox("Tsunami Alerts Only", value=False)

    filtered = df.copy()
    if isinstance(selected_dates, tuple) and len(selected_dates) == 2:
        start_d, end_d = selected_dates
        filtered = filtered[(filtered["event_dt"].dt.date >= start_d) & (filtered["event_dt"].dt.date <= end_d)]

    filtered = filtered[
        filtered["magnitude"].isna()
        | ((filtered["magnitude"] >= mag_range[0]) & (filtered["magnitude"] <= mag_range[1]))
    ]
    if selected_regions:
        filtered = filtered[filtered["region"].isin(selected_regions)]
    if tsunami_only:
        filtered = filtered[filtered["tsunami_flag"] == 1]

    if filtered.empty:
        st.info("No earthquake records match the selected filters.")
        return

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Total Earthquakes", f"{len(filtered):,}")
    avg_mag = filtered["magnitude"].mean()
    max_mag = filtered["magnitude"].max()
    avg_depth = filtered["depth_km"].mean()
    tsunami_count = int(filtered["tsunami_flag"].sum())

    k2.metric("Average Magnitude", f"{avg_mag:.2f}" if pd.notna(avg_mag) else "N/A")
    k3.metric("Maximum Magnitude", f"{max_mag:.2f}" if pd.notna(max_mag) else "N/A")
    k4.metric("Average Depth (km)", f"{avg_depth:.1f}" if pd.notna(avg_depth) else "N/A")
    k5.metric("Tsunami Alerts", f"{tsunami_count:,}")

    st.divider()

    st.subheader("Global Seismic Activity & Local Weather Map")
    map_df = filtered.dropna(subset=["latitude", "longitude"]).copy()
    map_df["marker_size"] = map_df["magnitude"].fillna(0.5).clip(lower=0.5) + 1.0

    fig_map = px.scatter_geo(
        map_df,
        lat="latitude",
        lon="longitude",
        color="magnitude",
        size="marker_size",
        hover_name="place_description",
        hover_data={
            "magnitude": ":.2f",
            "depth_km": ":.1f",
            "temperature_c": ":.1f",
            "wind_speed_kmh": ":.1f",
            "weather_condition": True,
            "event_timestamp_utc": True,
            "marker_size": False,
        },
        color_continuous_scale="Turbo",
        projection="natural earth",
        height=460,
    )
    fig_map.update_layout(margin=dict(l=0, r=0, t=10, b=0), geo=dict(showland=True, showcountries=True))
    st.plotly_chart(fig_map, width="stretch")

    col_a, col_b = st.columns(2)

    with col_a:
        st.subheader("Earthquake Magnitude Distribution")
        fig_mag = px.histogram(
            filtered.dropna(subset=["magnitude"]),
            x="magnitude",
            color="magnitude_category",
            nbins=25,
            labels={"magnitude": "Magnitude", "count": "Event Count"},
            template="plotly_white",
        )
        fig_mag.update_layout(bargap=0.08, legend_title_text="Severity")
        st.plotly_chart(fig_mag, width="stretch")

    with col_b:
        st.subheader("Earthquakes Over Time (Hourly UTC)")
        timeline = (
            filtered.dropna(subset=["event_dt"])
            .assign(event_hour=lambda d: d["event_dt"].dt.floor("h"))
            .groupby("event_hour", as_index=False)
            .agg(event_count=("earthquake_id", "count"), avg_magnitude=("magnitude", "mean"))
        )
        fig_time = px.bar(
            timeline,
            x="event_hour",
            y="event_count",
            hover_data={"avg_magnitude": ":.2f"},
            labels={"event_hour": "Time (UTC)", "event_count": "Earthquake Count"},
            template="plotly_white",
        )
        st.plotly_chart(fig_time, width="stretch")

    col_c, col_d = st.columns(2)

    with col_c:
        st.subheader("Magnitude vs. Depth (km)")
        fig_depth = px.scatter(
            filtered.dropna(subset=["magnitude", "depth_km"]),
            x="depth_km",
            y="magnitude",
            color="magnitude_category",
            hover_name="place_description",
            hover_data=["region", "tsunami_flag"],
            labels={"depth_km": "Depth (km)", "magnitude": "Magnitude"},
            template="plotly_white",
        )
        st.plotly_chart(fig_depth, width="stretch")

    with col_d:
        st.subheader("Top 15 Regions by Earthquake Count")
        regional = (
            filtered.groupby("region", as_index=False)
            .agg(earthquake_count=("earthquake_id", "count"), avg_magnitude=("magnitude", "mean"))
            .sort_values("earthquake_count", ascending=False)
            .head(15)
        )
        fig_reg = px.bar(
            regional.sort_values("earthquake_count", ascending=True),
            x="earthquake_count",
            y="region",
            orientation="h",
            color="avg_magnitude",
            color_continuous_scale="YlOrRd",
            labels={"earthquake_count": "Earthquakes", "region": "Region", "avg_magnitude": "Avg Mag"},
            template="plotly_white",
        )
        st.plotly_chart(fig_reg, width="stretch")

    col_e, col_f = st.columns(2)

    with col_e:
        st.subheader("Surface Temperature Distribution at Epicenters")
        wx_temp = filtered.dropna(subset=["temperature_c"])
        fig_temp = px.histogram(
            wx_temp,
            x="temperature_c",
            color="temperature_band",
            nbins=24,
            labels={"temperature_c": "Temperature (°C)"},
            template="plotly_white",
        )
        fig_temp.update_layout(bargap=0.08)
        st.plotly_chart(fig_temp, width="stretch")

    with col_f:
        st.subheader("Humidity vs. Wind Speed Analysis")
        wx_wind = filtered.dropna(subset=["relative_humidity_pct", "wind_speed_kmh"])
        fig_wind = px.scatter(
            wx_wind,
            x="relative_humidity_pct",
            y="wind_speed_kmh",
            color="weather_condition",
            hover_name="place_description",
            hover_data=["temperature_c", "surface_pressure_hpa"],
            labels={
                "relative_humidity_pct": "Relative Humidity (%)",
                "wind_speed_kmh": "Wind Speed (km/h)",
            },
            template="plotly_white",
        )
        st.plotly_chart(fig_wind, width="stretch")

    st.subheader("Recent Earthquakes & Enriched Surface Weather")
    table_cols = [
        "event_timestamp_utc",
        "earthquake_id",
        "place_description",
        "region",
        "magnitude",
        "magnitude_category",
        "depth_km",
        "tsunami_flag",
        "temperature_c",
        "relative_humidity_pct",
        "wind_speed_kmh",
        "weather_condition",
        "event_url",
    ]
    recent_df = (
        filtered.sort_values("event_dt", ascending=False)[table_cols]
        .head(100)
        .reset_index(drop=True)
    )
    st.dataframe(
        recent_df,
        width="stretch",
        hide_index=True,
        column_config={
            "event_url": st.column_config.LinkColumn("USGS Link", display_text="View"),
            "magnitude": st.column_config.NumberColumn("Mag", format="%.2f"),
            "depth_km": st.column_config.NumberColumn("Depth (km)", format="%.1f"),
            "temperature_c": st.column_config.NumberColumn("Temp (°C)", format="%.1f"),
            "wind_speed_kmh": st.column_config.NumberColumn("Wind (km/h)", format="%.1f"),
        },
    )


if __name__ == "__main__":
    main()
