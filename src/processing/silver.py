"""Silver Layer: Flatten GeoJSON, standardize types, deduplicate, enrich with weather, and validate.

Supports:
  - Spark + Delta Lake MERGE execution (Databricks / Spark clusters)
  - Local Pandas + Parquet execution (without JVM/Spark)
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd

from src.database.load_data import extract_region, normalize_utc_timestamp
from src.ingestion.ingest import parse_earthquake_feature
from src.ingestion.utils import DATA_DIR, get_logger, round_coordinates, utc_now_iso
from src.ingestion.weather_api import extract_weather_attributes
from src.processing.bronze import BRONZE_DIR
from src.processing.validation import validate_records_dataframe, validate_silver_spark_df

SILVER_DIR = DATA_DIR / "silver"
logger = get_logger(__name__)


def transform_bronze_to_silver_local(
    bronze_eq_df: pd.DataFrame,
    bronze_wx_df: pd.DataFrame,
    coord_precision: int = 2,
) -> pd.DataFrame:
    """Flatten Bronze JSON payloads, enrich with nearest coordinate weather, and standardize types."""
    eq_records: List[Dict[str, Any]] = []
    for _, row in bronze_eq_df.iterrows():
        feature = json.loads(row["raw_feature_json"])
        parsed = parse_earthquake_feature(feature, ingested_at_utc=row.get("ingested_at_utc"))
        lat, lon = parsed.get("latitude"), parsed.get("longitude")
        if lat is not None and lon is not None:
            r_lat, r_lon = round_coordinates(lat, lon, precision=coord_precision)
            parsed["rounded_latitude"] = r_lat
            parsed["rounded_longitude"] = r_lon
            parsed["coord_key"] = f"{r_lat},{r_lon}"
        else:
            parsed["rounded_latitude"] = None
            parsed["rounded_longitude"] = None
            parsed["coord_key"] = None
        parsed["region"] = extract_region(parsed.get("place"))
        parsed["tsunami_flag"] = 1 if parsed.get("tsunami") == 1 else 0
        eq_records.append(parsed)

    eq_df = pd.DataFrame(eq_records)
    if eq_df.empty:
        return eq_df

    wx_records: List[Dict[str, Any]] = []
    if not bronze_wx_df.empty:
        for _, row in bronze_wx_df.iterrows():
            raw_wx = json.loads(row["raw_response_json"])
            attrs = extract_weather_attributes(raw_wx)
            attrs["coord_key"] = row.get("coord_key")
            attrs["weather_observation_utc"] = normalize_utc_timestamp(attrs.get("observation_time_utc"))
            attrs["weather_fetched_at_utc"] = row.get("fetched_at_utc")
            wx_records.append(attrs)

    wx_df = pd.DataFrame(wx_records)
    if not wx_df.empty:
        wx_df = (
            wx_df.sort_values(by=["weather_fetched_at_utc"], ascending=False)
            .drop_duplicates(subset=["coord_key"], keep="first")
        )
        merged = eq_df.merge(
            wx_df[
                [
                    "coord_key",
                    "weather_observation_utc",
                    "weather_fetched_at_utc",
                    "temperature_c",
                    "relative_humidity_pct",
                    "wind_speed_kmh",
                    "wind_direction_deg",
                    "surface_pressure_hpa",
                    "precipitation_mm",
                    "weather_code",
                    "is_day",
                    "elevation_m",
                ]
            ],
            on="coord_key",
            how="left",
        )
    else:
        merged = eq_df.copy()
        for col in [
            "weather_observation_utc",
            "weather_fetched_at_utc",
            "temperature_c",
            "relative_humidity_pct",
            "wind_speed_kmh",
            "wind_direction_deg",
            "surface_pressure_hpa",
            "precipitation_mm",
            "weather_code",
            "is_day",
            "elevation_m",
        ]:
            merged[col] = None

    merged["silver_processed_at_utc"] = utc_now_iso()
    return merged


def run_silver_local(
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
    coord_precision: int = 2,
) -> Dict[str, Any]:
    """Execute Silver transformation and Data Quality validation locally."""
    silver_dir.mkdir(parents=True, exist_ok=True)
    bronze_eq_path = bronze_dir / "bronze_earthquakes.parquet"
    bronze_wx_path = bronze_dir / "bronze_weather.parquet"

    if not bronze_eq_path.exists():
        raise FileNotFoundError(f"Bronze earthquakes table not found: {bronze_eq_path}")

    bronze_eq_df = pd.read_parquet(bronze_eq_path)
    bronze_wx_df = pd.read_parquet(bronze_wx_path) if bronze_wx_path.exists() else pd.DataFrame()

    enriched_df = transform_bronze_to_silver_local(
        bronze_eq_df=bronze_eq_df,
        bronze_wx_df=bronze_wx_df,
        coord_precision=coord_precision,
    )

    valid_df, quarantined_df, dq_report = validate_records_dataframe(enriched_df, save_report=True)

    silver_out = silver_dir / "silver_earthquake_weather.parquet"
    quarantine_out = silver_dir / "silver_quarantine.parquet"

    valid_df.to_parquet(silver_out, index=False)
    if not quarantined_df.empty:
        quarantined_df.to_parquet(quarantine_out, index=False)

    summary = {
        "layer": "silver",
        "engine": "local",
        "silver_valid_rows": len(valid_df),
        "quarantined_rows": len(quarantined_df),
        "silver_path": str(silver_out),
        "dq_report": dq_report,
    }
    logger.info("Silver local run complete: valid=%d quarantined=%d", len(valid_df), len(quarantined_df))
    return summary


def build_silver_spark_df(bronze_eq_df, bronze_wx_df, coord_precision: int = 2):
    """Flatten Bronze Spark DataFrames, deduplicate, enrich with weather, and validate."""
    from pyspark.sql import Window, functions as F

    eq_flat = bronze_eq_df.select(
        F.coalesce(F.col("earthquake_id"), F.col("raw_feature.id")).cast("string").alias("earthquake_id"),
        F.col("raw_feature.properties.mag").cast("double").alias("magnitude"),
        F.col("raw_feature.properties.magType").cast("string").alias("mag_type"),
        F.col("raw_feature.properties.place").cast("string").alias("place"),
        F.col("raw_feature.properties.time").cast("long").alias("event_time_ms"),
        F.to_utc_timestamp((F.col("raw_feature.properties.time") / 1000.0).cast("timestamp"), "UTC").alias(
            "event_timestamp_utc"
        ),
        F.col("raw_feature.properties.updated").cast("long").alias("updated_time_ms"),
        F.to_utc_timestamp((F.col("raw_feature.properties.updated") / 1000.0).cast("timestamp"), "UTC").alias(
            "updated_timestamp_utc"
        ),
        F.col("raw_feature.geometry.coordinates").getItem(0).cast("double").alias("longitude"),
        F.col("raw_feature.geometry.coordinates").getItem(1).cast("double").alias("latitude"),
        F.col("raw_feature.geometry.coordinates").getItem(2).cast("double").alias("depth_km"),
        F.coalesce(F.col("raw_feature.properties.tsunami").cast("int"), F.lit(0)).alias("tsunami_flag"),
        F.col("raw_feature.properties.alert").cast("string").alias("alert"),
        F.col("raw_feature.properties.sig").cast("int").alias("significance"),
        F.col("raw_feature.properties.status").cast("string").alias("status"),
        F.col("raw_feature.properties.url").cast("string").alias("event_url"),
        F.col("ingested_at_utc"),
    )

    eq_with_coords = (
        eq_flat.withColumn("rounded_latitude", F.round(F.col("latitude"), coord_precision))
        .withColumn("rounded_longitude", F.round(F.col("longitude"), coord_precision))
        .withColumn(
            "coord_key",
            F.concat_ws(",", F.col("rounded_latitude").cast("string"), F.col("rounded_longitude").cast("string")),
        )
        .withColumn(
            "region",
            F.when(F.col("place").contains(","), F.trim(F.element_at(F.split(F.col("place"), ","), -1)))
            .when(F.col("place").contains(" of "), F.trim(F.element_at(F.split(F.col("place"), " of "), -1)))
            .otherwise(F.coalesce(F.col("place"), F.lit("Unknown"))),
        )
    )

    eq_window = Window.partitionBy("earthquake_id").orderBy(
        F.col("updated_time_ms").desc_nulls_last(),
        F.col("ingested_at_utc").desc_nulls_last(),
    )
    eq_dedup = (
        eq_with_coords.withColumn("_rn", F.row_number().over(eq_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    wx_window = Window.partitionBy("coord_key").orderBy(F.col("fetched_at_utc").desc_nulls_last())
    wx_flat = (
        bronze_wx_df.select(
            F.col("coord_key").cast("string").alias("wx_coord_key"),
            F.col("fetched_at_utc").cast("string").alias("weather_fetched_at_utc"),
            F.col("raw_response.current.time").cast("string").alias("weather_observation_utc"),
            F.col("raw_response.current.temperature_2m").cast("double").alias("temperature_c"),
            F.col("raw_response.current.relative_humidity_2m").cast("double").alias("relative_humidity_pct"),
            F.col("raw_response.current.wind_speed_10m").cast("double").alias("wind_speed_kmh"),
            F.col("raw_response.current.wind_direction_10m").cast("double").alias("wind_direction_deg"),
            F.col("raw_response.current.surface_pressure").cast("double").alias("surface_pressure_hpa"),
            F.col("raw_response.current.precipitation").cast("double").alias("precipitation_mm"),
            F.col("raw_response.current.weather_code").cast("int").alias("weather_code"),
            F.col("raw_response.current.is_day").cast("int").alias("is_day"),
            F.col("raw_response.elevation").cast("double").alias("elevation_m"),
            F.col("coord_key"),
            F.col("fetched_at_utc"),
        )
        .withColumn("_rn", F.row_number().over(wx_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "coord_key", "fetched_at_utc")
    )

    enriched = (
        eq_dedup.join(wx_flat, eq_dedup["coord_key"] == wx_flat["wx_coord_key"], how="left")
        .drop("wx_coord_key")
        .withColumn("silver_processed_at_utc", F.current_timestamp())
    )

    valid_df, quarantined_df = validate_silver_spark_df(enriched)
    return valid_df, quarantined_df


def merge_silver_delta_spark(spark, silver_df, target_table: Optional[str] = None, target_path: Optional[str] = None) -> None:
    """Upsert Silver records into Delta Lake table using MERGE on earthquake_id."""
    from delta.tables import DeltaTable

    merge_condition = "tgt.earthquake_id = src.earthquake_id"
    update_condition = (
        "src.updated_time_ms IS NULL OR tgt.updated_time_ms IS NULL OR src.updated_time_ms >= tgt.updated_time_ms"
    )

    if target_table:
        if spark.catalog.tableExists(target_table):
            delta_tbl = DeltaTable.forName(spark, target_table)
            (
                delta_tbl.alias("tgt")
                .merge(silver_df.alias("src"), merge_condition)
                .whenMatchedUpdateAll(condition=update_condition)
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            silver_df.write.format("delta").mode("overwrite").saveAsTable(target_table)
    elif target_path:
        if DeltaTable.isDeltaTable(spark, target_path):
            delta_tbl = DeltaTable.forPath(spark, target_path)
            (
                delta_tbl.alias("tgt")
                .merge(silver_df.alias("src"), merge_condition)
                .whenMatchedUpdateAll(condition=update_condition)
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            silver_df.write.format("delta").mode("overwrite").save(target_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="GeoPulse Silver Layer Transformation")
    parser.add_argument("--engine", choices=["local", "spark"], default="local")
    args = parser.parse_args()

    if args.engine == "local":
        print(run_silver_local())
    else:
        raise RuntimeError(
            "Spark engine execution requires Databricks or a Spark+Delta runtime. "
            "Use notebooks/02_silver_transformation.py on Databricks or run with --engine local."
        )


if __name__ == "__main__":
    main()

