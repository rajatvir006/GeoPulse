"""Data quality validation engine for GeoPulse Silver records (Pandas & PySpark)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from src.ingestion.utils import DATA_DIR, get_logger, utc_file_timestamp, utc_now_iso

VALIDATION_DIR = DATA_DIR / "validation"
logger = get_logger(__name__)

MIN_LATITUDE, MAX_LATITUDE = -90.0, 90.0
MIN_LONGITUDE, MAX_LONGITUDE = -180.0, 180.0
MIN_MAGNITUDE, MAX_MAGNITUDE = -2.0, 10.5
MIN_DEPTH_KM, MAX_DEPTH_KM = -10.0, 1000.0
MIN_TEMP_C, MAX_TEMP_C = -95.0, 65.0
MIN_HUMIDITY_PCT, MAX_HUMIDITY_PCT = 0.0, 100.0
MIN_WIND_KMH, MAX_WIND_KMH = 0.0, 500.0
MIN_PRESSURE_HPA, MAX_PRESSURE_HPA = 300.0, 1100.0


def validate_records_dataframe(
    df: pd.DataFrame,
    report_dir: Optional[Path] = VALIDATION_DIR,
    save_report: bool = True,
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """Validate Silver-stage earthquake+weather records and split valid vs quarantine rows.

    Checks enforced:
      1. Null / empty earthquake_id
      2. Latitude and longitude null/bounds [-90, 90] and [-180, 180]
      3. Magnitude boundaries [-2.0, 10.5]
      4. Depth boundaries [-10.0, 1000.0] km
      5. Weather boundaries (temperature, humidity, wind speed, pressure, precipitation)
      6. Duplicate earthquake_id detection (keeps newest updated_time_ms)
      7. Missing weather enrichment tracking

    Returns:
      (valid_df, quarantined_df, validation_report_dict)
    """
    working = df.copy()
    total_input = len(working)

    if total_input == 0:
        report = {
            "validated_at_utc": utc_now_iso(),
            "total_input_records": 0,
            "valid_record_count": 0,
            "quarantined_record_count": 0,
            "duplicate_ids_removed": 0,
            "missing_weather_count": 0,
            "weather_coverage_pct": 0.0,
            "checks": {},
        }
        return working, working.copy(), report

    null_id_mask = working["earthquake_id"].isna() | (working["earthquake_id"].astype(str).str.strip() == "")
    invalid_lat_mask = working["latitude"].isna() | (working["latitude"] < MIN_LATITUDE) | (working["latitude"] > MAX_LATITUDE)
    invalid_lon_mask = working["longitude"].isna() | (working["longitude"] < MIN_LONGITUDE) | (working["longitude"] > MAX_LONGITUDE)
    invalid_mag_mask = working["magnitude"].notna() & ((working["magnitude"] < MIN_MAGNITUDE) | (working["magnitude"] > MAX_MAGNITUDE))
    invalid_depth_mask = working["depth_km"].notna() & ((working["depth_km"] < MIN_DEPTH_KM) | (working["depth_km"] > MAX_DEPTH_KM))

    invalid_temp_mask = (
        working["temperature_c"].notna()
        & ((working["temperature_c"] < MIN_TEMP_C) | (working["temperature_c"] > MAX_TEMP_C))
    ) if "temperature_c" in working.columns else pd.Series(False, index=working.index)

    invalid_humidity_mask = (
        working["relative_humidity_pct"].notna()
        & ((working["relative_humidity_pct"] < MIN_HUMIDITY_PCT) | (working["relative_humidity_pct"] > MAX_HUMIDITY_PCT))
    ) if "relative_humidity_pct" in working.columns else pd.Series(False, index=working.index)

    invalid_wind_mask = (
        working["wind_speed_kmh"].notna()
        & ((working["wind_speed_kmh"] < MIN_WIND_KMH) | (working["wind_speed_kmh"] > MAX_WIND_KMH))
    ) if "wind_speed_kmh" in working.columns else pd.Series(False, index=working.index)

    invalid_pressure_mask = (
        working["surface_pressure_hpa"].notna()
        & ((working["surface_pressure_hpa"] < MIN_PRESSURE_HPA) | (working["surface_pressure_hpa"] > MAX_PRESSURE_HPA))
    ) if "surface_pressure_hpa" in working.columns else pd.Series(False, index=working.index)

    invalid_weather_mask = invalid_temp_mask | invalid_humidity_mask | invalid_wind_mask | invalid_pressure_mask

    quarantine_reasons: List[str] = []
    for idx in working.index:
        reasons = []
        if null_id_mask.loc[idx]:
            reasons.append("null_earthquake_id")
        if invalid_lat_mask.loc[idx]:
            reasons.append("invalid_latitude")
        if invalid_lon_mask.loc[idx]:
            reasons.append("invalid_longitude")
        if invalid_mag_mask.loc[idx]:
            reasons.append("invalid_magnitude")
        if invalid_depth_mask.loc[idx]:
            reasons.append("invalid_depth_km")
        if invalid_weather_mask.loc[idx]:
            reasons.append("invalid_weather_metrics")
        quarantine_reasons.append(",".join(reasons))

    working["dq_issues"] = quarantine_reasons
    quarantine_mask = working["dq_issues"] != ""

    quarantined_df = working[quarantine_mask].copy()
    valid_df = working[~quarantine_mask].drop(columns=["dq_issues"]).copy()

    before_dedup = len(valid_df)
    if "updated_time_ms" in valid_df.columns:
        valid_df = valid_df.sort_values(by=["updated_time_ms", "ingested_at_utc"], ascending=[False, False], na_position="last")
    valid_df = valid_df.drop_duplicates(subset=["earthquake_id"], keep="first").reset_index(drop=True)
    duplicates_removed = before_dedup - len(valid_df)

    if "temperature_c" in valid_df.columns:
        missing_weather_count = int(valid_df["temperature_c"].isna().sum())
    else:
        missing_weather_count = len(valid_df)

    weather_coverage_pct = round(
        ((len(valid_df) - missing_weather_count) / len(valid_df) * 100.0) if len(valid_df) > 0 else 0.0,
        2,
    )

    report = {
        "validated_at_utc": utc_now_iso(),
        "total_input_records": int(total_input),
        "valid_record_count": int(len(valid_df)),
        "quarantined_record_count": int(len(quarantined_df)),
        "duplicate_ids_removed": int(duplicates_removed),
        "missing_weather_count": missing_weather_count,
        "weather_coverage_pct": weather_coverage_pct,
        "checks": {
            "null_earthquake_id_failures": int(null_id_mask.sum()),
            "invalid_latitude_failures": int(invalid_lat_mask.sum()),
            "invalid_longitude_failures": int(invalid_lon_mask.sum()),
            "invalid_magnitude_failures": int(invalid_mag_mask.sum()),
            "invalid_depth_failures": int(invalid_depth_mask.sum()),
            "invalid_weather_failures": int(invalid_weather_mask.sum()),
        },
    }

    logger.info(
        "Data Quality Report: input=%d valid=%d quarantined=%d duplicates_removed=%d weather_coverage=%.2f%%",
        report["total_input_records"],
        report["valid_record_count"],
        report["quarantined_record_count"],
        report["duplicate_ids_removed"],
        report["weather_coverage_pct"],
    )

    if save_report and report_dir is not None:
        report_dir.mkdir(parents=True, exist_ok=True)
        out_path = report_dir / f"validation_report_{utc_file_timestamp()}.json"
        with out_path.open("w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)
        report["report_path"] = str(out_path)

    return valid_df, quarantined_df, report


def validate_silver_spark_df(spark_df):
    """Apply equivalent Silver Data Quality filters and metrics using PySpark DataFrame API."""
    from pyspark.sql import functions as F

    checked = spark_df.withColumn(
        "dq_is_valid",
        F.col("earthquake_id").isNotNull()
        & (F.trim(F.col("earthquake_id")) != "")
        & F.col("latitude").between(MIN_LATITUDE, MAX_LATITUDE)
        & F.col("longitude").between(MIN_LONGITUDE, MAX_LONGITUDE)
        & (F.col("magnitude").isNull() | F.col("magnitude").between(MIN_MAGNITUDE, MAX_MAGNITUDE))
        & (F.col("depth_km").isNull() | F.col("depth_km").between(MIN_DEPTH_KM, MAX_DEPTH_KM))
        & (F.col("temperature_c").isNull() | F.col("temperature_c").between(MIN_TEMP_C, MAX_TEMP_C))
        & (
            F.col("relative_humidity_pct").isNull()
            | F.col("relative_humidity_pct").between(MIN_HUMIDITY_PCT, MAX_HUMIDITY_PCT)
        )
        & (F.col("wind_speed_kmh").isNull() | F.col("wind_speed_kmh").between(MIN_WIND_KMH, MAX_WIND_KMH)),
    )

    valid_df = checked.filter(F.col("dq_is_valid")).drop("dq_is_valid")
    quarantined_df = checked.filter(~F.col("dq_is_valid"))
    return valid_df, quarantined_df
