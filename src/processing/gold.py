"""Gold Layer: Build Dimensional Star Schema and analytical aggregations.

Dimensions:
  - DimLocation
  - DimDate
  - DimTime
  - DimMagnitude
  - DimWeather

Fact:
  - FactEarthquakeWeather

Supports:
  - Spark + Delta Lake MERGE execution (Databricks / Spark clusters)
  - Local Pandas + Parquet execution (for Streamlit dashboard & local runs)
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any, Dict

import pandas as pd

from src.database.load_data import (
    _band_humidity,
    _band_temperature,
    _band_wind,
    classify_magnitude,
    decode_wmo_weather_code,
)
from src.ingestion.utils import DATA_DIR, get_logger
from src.processing.silver import SILVER_DIR

GOLD_DIR = DATA_DIR / "gold"
logger = get_logger(__name__)


def build_gold_star_schema_local(silver_df: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    """Transform Silver dataframe into Star Schema dimension, fact, and summary tables."""
    if silver_df.empty:
        return {}

    df = silver_df.copy()
    df["event_dt"] = pd.to_datetime(df["event_timestamp_utc"], utc=True, errors="coerce")
    df = df.dropna(subset=["event_dt"]).reset_index(drop=True)

    dim_location = (
        df[["latitude", "longitude", "rounded_latitude", "rounded_longitude", "place", "region"]]
        .drop_duplicates(subset=["latitude", "longitude"])
        .rename(columns={"place": "place_description"})
        .reset_index(drop=True)
    )
    dim_location["location_sk"] = dim_location.index + 1

    dates = df["event_dt"].dt.tz_convert("UTC")
    dim_date = pd.DataFrame(
        {
            "date_sk": dates.dt.strftime("%Y%m%d").astype(int),
            "full_date": dates.dt.strftime("%Y-%m-%d"),
            "year": dates.dt.year,
            "quarter": dates.dt.quarter,
            "month": dates.dt.month,
            "month_name": dates.dt.strftime("%B"),
            "day_of_month": dates.dt.day,
            "day_of_week": dates.dt.dayofweek,
            "day_name": dates.dt.strftime("%A"),
            "is_weekend": (dates.dt.dayofweek >= 5).astype(int),
        }
    ).drop_duplicates(subset=["date_sk"]).reset_index(drop=True)

    def _time_bucket(hour: int) -> str:
        if hour < 6:
            return "Night (00-05)"
        if hour < 12:
            return "Morning (06-11)"
        if hour < 18:
            return "Afternoon (12-17)"
        return "Evening (18-23)"

    dim_time = pd.DataFrame(
        {
            "time_sk": dates.dt.hour * 100 + dates.dt.minute,
            "time_utc": dates.dt.strftime("%H:%M:00"),
            "hour_24": dates.dt.hour,
            "minute": dates.dt.minute,
            "time_of_day_bucket": [_time_bucket(int(h)) for h in dates.dt.hour],
        }
    ).drop_duplicates(subset=["time_sk"]).reset_index(drop=True)

    mag_rows = [classify_magnitude(v) for v in [None, 1.0, 3.0, 4.5, 5.5, 6.5, 7.5, 8.5]]
    dim_magnitude = pd.DataFrame(
        mag_rows,
        columns=["magnitude_category", "min_magnitude", "max_magnitude", "severity_description"],
    )
    dim_magnitude["magnitude_sk"] = dim_magnitude.index + 1

    df["weather_condition"] = df["weather_code"].apply(
        lambda c: decode_wmo_weather_code(int(c)) if pd.notna(c) else "Unknown"
    )
    df["temperature_band"] = df["temperature_c"].apply(lambda v: _band_temperature(v if pd.notna(v) else None))
    df["wind_category"] = df["wind_speed_kmh"].apply(lambda v: _band_wind(v if pd.notna(v) else None))
    df["humidity_band"] = df["relative_humidity_pct"].apply(lambda v: _band_humidity(v if pd.notna(v) else None))

    dim_weather = (
        df[["weather_code", "weather_condition", "temperature_band", "wind_category", "humidity_band"]]
        .drop_duplicates()
        .reset_index(drop=True)
    )
    dim_weather["weather_sk"] = dim_weather.index + 1

    df["date_sk"] = dates.dt.strftime("%Y%m%d").astype(int)
    df["time_sk"] = dates.dt.hour * 100 + dates.dt.minute
    df["magnitude_category"] = df["magnitude"].apply(
        lambda m: classify_magnitude(float(m) if pd.notna(m) else None)[0]
    )

    fact = df.merge(
        dim_location[["location_sk", "latitude", "longitude"]],
        on=["latitude", "longitude"],
        how="left",
    ).merge(
        dim_magnitude[["magnitude_sk", "magnitude_category"]],
        on="magnitude_category",
        how="left",
    ).merge(
        dim_weather,
        on=["weather_code", "weather_condition", "temperature_band", "wind_category", "humidity_band"],
        how="left",
    )

    fact_table = fact[
        [
            "earthquake_id",
            "location_sk",
            "date_sk",
            "time_sk",
            "magnitude_sk",
            "weather_sk",
            "magnitude",
            "depth_km",
            "significance",
            "tsunami_flag",
            "temperature_c",
            "relative_humidity_pct",
            "wind_speed_kmh",
            "wind_direction_deg",
            "surface_pressure_hpa",
            "precipitation_mm",
            "is_day",
            "alert",
            "status",
            "event_url",
            "event_timestamp_utc",
            "updated_timestamp_utc",
            "ingested_at_utc",
        ]
    ].rename(columns={"alert": "alert_level", "updated_timestamp_utc": "updated_at_utc"}).reset_index(drop=True)
    fact_table.insert(0, "earthquake_fact_sk", fact_table.index + 1)

    regional_summary = (
        fact_table.merge(dim_location[["location_sk", "region"]], on="location_sk", how="left")
        .groupby("region", dropna=False)
        .agg(
            earthquake_count=("earthquake_id", "count"),
            avg_magnitude=("magnitude", "mean"),
            max_magnitude=("magnitude", "max"),
            avg_depth_km=("depth_km", "mean"),
            tsunami_alerts=("tsunami_flag", "sum"),
            avg_temperature_c=("temperature_c", "mean"),
            avg_wind_speed_kmh=("wind_speed_kmh", "mean"),
        )
        .reset_index()
        .sort_values(by="earthquake_count", ascending=False)
    )

    return {
        "DimLocation": dim_location,
        "DimDate": dim_date,
        "DimTime": dim_time,
        "DimMagnitude": dim_magnitude,
        "DimWeather": dim_weather,
        "FactEarthquakeWeather": fact_table,
        "GoldRegionalSummary": regional_summary,
    }


def run_gold_local(
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
) -> Dict[str, Any]:
    """Generate Gold Star Schema Parquet tables from Silver Parquet output."""
    gold_dir.mkdir(parents=True, exist_ok=True)
    silver_path = silver_dir / "silver_earthquake_weather.parquet"
    if not silver_path.exists():
        raise FileNotFoundError(f"Silver Parquet file not found: {silver_path}")

    silver_df = pd.read_parquet(silver_path)
    tables = build_gold_star_schema_local(silver_df)

    written: Dict[str, int] = {}
    for table_name, table_df in tables.items():
        out_path = gold_dir / f"{table_name}.parquet"
        table_df.to_parquet(out_path, index=False)
        written[table_name] = len(table_df)

    summary = {
        "layer": "gold",
        "engine": "local",
        "gold_dir": str(gold_dir),
        "table_row_counts": written,
    }
    logger.info("Gold local run complete: %s", summary)
    return summary


def build_gold_star_schema_spark(silver_df) -> Dict[str, Any]:
    """Build Star Schema DataFrames from a validated Silver Spark DataFrame."""
    from pyspark.sql import functions as F

    dim_location = (
        silver_df.select(
            "latitude",
            "longitude",
            "rounded_latitude",
            "rounded_longitude",
            F.col("place").alias("place_description"),
            "region",
        )
        .dropDuplicates(["latitude", "longitude"])
        .withColumn("location_sk", F.abs(F.xxhash64("latitude", "longitude")))
    )

    dim_date = (
        silver_df.select(F.to_date("event_timestamp_utc").alias("full_date"))
        .dropna()
        .dropDuplicates(["full_date"])
        .withColumn("date_sk", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("day_of_month", F.dayofmonth("full_date"))
        .withColumn("day_of_week", F.dayofweek("full_date"))
        .withColumn("day_name", F.date_format("full_date", "EEEE"))
        .withColumn("is_weekend", F.when(F.dayofweek("full_date").isin(1, 7), F.lit(1)).otherwise(F.lit(0)))
    )

    dim_time = (
        silver_df.select(
            F.hour("event_timestamp_utc").alias("hour_24"),
            F.minute("event_timestamp_utc").alias("minute"),
        )
        .dropna()
        .dropDuplicates(["hour_24", "minute"])
        .withColumn("time_sk", (F.col("hour_24") * 100 + F.col("minute")).cast("int"))
        .withColumn("time_utc", F.format_string("%02d:%02d:00", F.col("hour_24"), F.col("minute")))
        .withColumn(
            "time_of_day_bucket",
            F.when(F.col("hour_24") < 6, "Night (00-05)")
            .when(F.col("hour_24") < 12, "Morning (06-11)")
            .when(F.col("hour_24") < 18, "Afternoon (12-17)")
            .otherwise("Evening (18-23)"),
        )
    )

    mag_expr = (
        F.when(F.col("magnitude").isNull(), F.lit("Unknown"))
        .when(F.col("magnitude") < 2.0, F.lit("Micro"))
        .when(F.col("magnitude") < 4.0, F.lit("Minor"))
        .when(F.col("magnitude") < 5.0, F.lit("Light"))
        .when(F.col("magnitude") < 6.0, F.lit("Moderate"))
        .when(F.col("magnitude") < 7.0, F.lit("Strong"))
        .when(F.col("magnitude") < 8.0, F.lit("Major"))
        .otherwise(F.lit("Great"))
    )

    dim_magnitude = (
        silver_df.select(mag_expr.alias("magnitude_category"))
        .dropDuplicates(["magnitude_category"])
        .withColumn("magnitude_sk", F.abs(F.xxhash64("magnitude_category")))
        .withColumn(
            "severity_description",
            F.when(F.col("magnitude_category") == "Micro", "Microearthquake, rarely felt")
            .when(F.col("magnitude_category") == "Minor", "Often felt, rarely causes damage")
            .when(F.col("magnitude_category") == "Light", "Noticeable shaking, minimal damage")
            .when(F.col("magnitude_category") == "Moderate", "Moderate shaking, potential structural damage")
            .when(F.col("magnitude_category") == "Strong", "Strong shaking, destructive in populated areas")
            .when(F.col("magnitude_category") == "Major", "Major earthquake, serious widespread damage")
            .when(F.col("magnitude_category") == "Great", "Great earthquake, severe devastation")
            .otherwise("Magnitude not yet determined"),
        )
    )

    temp_band = (
        F.when(F.col("temperature_c").isNull(), F.lit("Unknown"))
        .when(F.col("temperature_c") < 0, F.lit("Freezing (<0°C)"))
        .when(F.col("temperature_c") < 15, F.lit("Cool (0-15°C)"))
        .when(F.col("temperature_c") < 25, F.lit("Mild (15-25°C)"))
        .otherwise(F.lit("Warm (>=25°C)"))
    )
    wind_band = (
        F.when(F.col("wind_speed_kmh").isNull(), F.lit("Unknown"))
        .when(F.col("wind_speed_kmh") < 10, F.lit("Calm (<10 km/h)"))
        .when(F.col("wind_speed_kmh") < 25, F.lit("Breezy (10-25 km/h)"))
        .when(F.col("wind_speed_kmh") < 50, F.lit("Windy (25-50 km/h)"))
        .otherwise(F.lit("High Wind (>=50 km/h)"))
    )
    humidity_band = (
        F.when(F.col("relative_humidity_pct").isNull(), F.lit("Unknown"))
        .when(F.col("relative_humidity_pct") < 30, F.lit("Dry (<30%)"))
        .when(F.col("relative_humidity_pct") < 70, F.lit("Moderate (30-70%)"))
        .otherwise(F.lit("Humid (>=70%)"))
    )

    silver_enriched = (
        silver_df.withColumn("temperature_band", temp_band)
        .withColumn("wind_category", wind_band)
        .withColumn("humidity_band", humidity_band)
        .withColumn("magnitude_category", mag_expr)
    )

    dim_weather = (
        silver_enriched.select("weather_code", "temperature_band", "wind_category", "humidity_band")
        .dropDuplicates()
        .withColumn("weather_sk", F.abs(F.xxhash64("weather_code", "temperature_band", "wind_category", "humidity_band")))
    )

    fact_df = (
        silver_enriched.select(
            "earthquake_id",
            F.abs(F.xxhash64("latitude", "longitude")).alias("location_sk"),
            F.date_format(F.to_date("event_timestamp_utc"), "yyyyMMdd").cast("int").alias("date_sk"),
            (F.hour("event_timestamp_utc") * 100 + F.minute("event_timestamp_utc")).cast("int").alias("time_sk"),
            F.abs(F.xxhash64("magnitude_category")).alias("magnitude_sk"),
            F.abs(F.xxhash64("weather_code", "temperature_band", "wind_category", "humidity_band")).alias("weather_sk"),
            "magnitude",
            "depth_km",
            "significance",
            "tsunami_flag",
            "temperature_c",
            "relative_humidity_pct",
            "wind_speed_kmh",
            "wind_direction_deg",
            "surface_pressure_hpa",
            "precipitation_mm",
            "is_day",
            F.col("alert").alias("alert_level"),
            "status",
            "event_url",
            "event_timestamp_utc",
            F.col("updated_timestamp_utc").alias("updated_at_utc"),
            "ingested_at_utc",
        )
    )

    regional_summary = (
        silver_enriched.groupBy("region")
        .agg(
            F.count("earthquake_id").alias("earthquake_count"),
            F.round(F.avg("magnitude"), 2).alias("avg_magnitude"),
            F.round(F.max("magnitude"), 2).alias("max_magnitude"),
            F.round(F.avg("depth_km"), 2).alias("avg_depth_km"),
            F.sum("tsunami_flag").alias("tsunami_alerts"),
            F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
            F.round(F.avg("wind_speed_kmh"), 2).alias("avg_wind_speed_kmh"),
        )
        .orderBy(F.col("earthquake_count").desc())
    )

    return {
        "DimLocation": dim_location,
        "DimDate": dim_date,
        "DimTime": dim_time,
        "DimMagnitude": dim_magnitude,
        "DimWeather": dim_weather,
        "FactEarthquakeWeather": fact_df,
        "GoldRegionalSummary": regional_summary,
    }


def merge_gold_delta_spark(spark, tables: Dict[str, Any], schema_prefix: str = "geopulse.gold") -> None:
    """Write or MERGE all Gold Star Schema tables into Delta Lake."""
    from delta.tables import DeltaTable

    key_map = {
        "DimLocation": "location_sk",
        "DimDate": "date_sk",
        "DimTime": "time_sk",
        "DimMagnitude": "magnitude_sk",
        "DimWeather": "weather_sk",
        "FactEarthquakeWeather": "earthquake_id",
        "GoldRegionalSummary": "region",
    }

    for table_name, df in tables.items():
        full_name = f"{schema_prefix}.{table_name}"
        pk = key_map[table_name]
        if spark.catalog.tableExists(full_name):
            delta_tbl = DeltaTable.forName(spark, full_name)
            (
                delta_tbl.alias("tgt")
                .merge(df.alias("src"), f"tgt.{pk} = src.{pk}")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            df.write.format("delta").mode("overwrite").saveAsTable(full_name)


def main() -> None:
    parser = argparse.ArgumentParser(description="GeoPulse Gold Layer Star Schema Builder")
    parser.add_argument("--engine", choices=["local", "spark"], default="local")
    args = parser.parse_args()

    if args.engine == "local":
        print(run_gold_local())
    else:
        raise RuntimeError(
            "Spark engine execution requires Databricks or a Spark+Delta runtime. "
            "Use notebooks/03_gold_star_schema.py on Databricks or run with --engine local."
        )


if __name__ == "__main__":
    main()

