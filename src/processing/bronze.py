"""Bronze Layer: Ingest raw JSON landing files while preserving original payloads.

Supports:
  - Spark + Delta Lake execution (for Databricks / Spark clusters)
  - Local Pandas + Parquet execution (for local pipeline runs without JVM/Spark)
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from src.ingestion.utils import (
    DATA_DIR,
    LANDING_EARTHQUAKES_DIR,
    LANDING_WEATHER_DIR,
    get_logger,
    utc_now_iso,
)

BRONZE_DIR = DATA_DIR / "bronze"
logger = get_logger(__name__)


def run_bronze_local(
    earthquakes_dir: Path = LANDING_EARTHQUAKES_DIR,
    weather_dir: Path = LANDING_WEATHER_DIR,
    output_dir: Path = BRONZE_DIR,
    include_samples: bool = False,
) -> Dict[str, Any]:
    """Ingest raw JSON files into local Bronze Parquet tables preserving raw payloads."""
    output_dir.mkdir(parents=True, exist_ok=True)
    ingested_at = utc_now_iso()

    eq_pattern = "*.json" if include_samples else "earthquakes_*.json"
    wx_pattern = "*.json" if include_samples else "weather_*.json"

    eq_rows: List[Dict[str, Any]] = []
    for eq_file in sorted(earthquakes_dir.glob(eq_pattern)):
        with eq_file.open("r", encoding="utf-8") as fh:
            payload = json.load(fh)
        for feature in payload.get("features", []):
            eq_rows.append(
                {
                    "earthquake_id": feature.get("id"),
                    "source_file": eq_file.name,
                    "raw_feature_json": json.dumps(feature, ensure_ascii=False),
                    "feed_generated_ms": (payload.get("metadata") or {}).get("generated"),
                    "ingested_at_utc": ingested_at,
                }
            )

    wx_rows: List[Dict[str, Any]] = []
    for wx_file in sorted(weather_dir.glob(wx_pattern)):
        with wx_file.open("r", encoding="utf-8") as fh:
            bundle = json.load(fh)
        for rec in bundle.get("records", []):
            wx_rows.append(
                {
                    "coord_key": rec.get("coord_key"),
                    "requested_latitude": rec.get("requested_latitude"),
                    "requested_longitude": rec.get("requested_longitude"),
                    "fetched_at_utc": rec.get("fetched_at_utc"),
                    "source_file": wx_file.name,
                    "raw_response_json": json.dumps(rec.get("raw_response", {}), ensure_ascii=False),
                    "ingested_at_utc": ingested_at,
                }
            )

    eq_df = pd.DataFrame(eq_rows)
    wx_df = pd.DataFrame(wx_rows)

    eq_out = output_dir / "bronze_earthquakes.parquet"
    wx_out = output_dir / "bronze_weather.parquet"

    if not eq_df.empty:
        eq_df.to_parquet(eq_out, index=False)
    if not wx_df.empty:
        wx_df.to_parquet(wx_out, index=False)

    summary = {
        "layer": "bronze",
        "engine": "local",
        "bronze_earthquakes_rows": len(eq_df),
        "bronze_weather_rows": len(wx_df),
        "earthquakes_path": str(eq_out),
        "weather_path": str(wx_out),
        "ingested_at_utc": ingested_at,
    }
    logger.info("Bronze local run complete: %s", summary)
    return summary


def ingest_bronze_earthquakes_spark(
    spark,
    landing_path: str,
    target_table: Optional[str] = None,
    target_path: Optional[str] = None,
):
    """Read raw USGS GeoJSON files into a Delta Bronze table with ingestion metadata."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    raw_df = spark.read.option("multiLine", "true").json(landing_path)
    exploded = raw_df.select(
        F.explode("features").alias("feature"),
        F.col("metadata.generated").alias("feed_generated_ms"),
        F.col("_metadata.file_path").alias("source_file"),
    )

    bronze_df = exploded.select(
        F.col("feature.id").cast("string").alias("earthquake_id"),
        F.col("source_file"),
        F.to_json(F.col("feature")).alias("raw_feature_json"),
        F.col("feature").alias("raw_feature"),
        F.col("feed_generated_ms").cast("long").alias("feed_generated_ms"),
        F.current_timestamp().alias("ingested_at_utc"),
    )

    if target_table:
        if spark.catalog.tableExists(target_table):
            delta_tbl = DeltaTable.forName(spark, target_table)
            (
                delta_tbl.alias("tgt")
                .merge(
                    bronze_df.dropDuplicates(["earthquake_id", "source_file"]).alias("src"),
                    "tgt.earthquake_id = src.earthquake_id AND tgt.source_file = src.source_file",
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            bronze_df.write.format("delta").mode("overwrite").saveAsTable(target_table)
    elif target_path:
        if DeltaTable.isDeltaTable(spark, target_path):
            delta_tbl = DeltaTable.forPath(spark, target_path)
            (
                delta_tbl.alias("tgt")
                .merge(
                    bronze_df.dropDuplicates(["earthquake_id", "source_file"]).alias("src"),
                    "tgt.earthquake_id = src.earthquake_id AND tgt.source_file = src.source_file",
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            bronze_df.write.format("delta").mode("overwrite").save(target_path)

    return bronze_df


def ingest_bronze_weather_spark(
    spark,
    landing_path: str,
    target_table: Optional[str] = None,
    target_path: Optional[str] = None,
):
    """Read raw Open-Meteo JSON bundles into a Delta Bronze table preserving raw payloads."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    raw_df = spark.read.option("multiLine", "true").json(landing_path)
    exploded = raw_df.select(
        F.explode("records").alias("rec"),
        F.col("_metadata.file_path").alias("source_file"),
    )

    bronze_df = exploded.select(
        F.col("rec.coord_key").cast("string").alias("coord_key"),
        F.col("rec.requested_latitude").cast("double").alias("requested_latitude"),
        F.col("rec.requested_longitude").cast("double").alias("requested_longitude"),
        F.col("rec.fetched_at_utc").cast("string").alias("fetched_at_utc"),
        F.col("source_file"),
        F.to_json(F.col("rec.raw_response")).alias("raw_response_json"),
        F.col("rec.raw_response").alias("raw_response"),
        F.current_timestamp().alias("ingested_at_utc"),
    )

    if target_table:
        if spark.catalog.tableExists(target_table):
            delta_tbl = DeltaTable.forName(spark, target_table)
            (
                delta_tbl.alias("tgt")
                .merge(
                    bronze_df.dropDuplicates(["coord_key", "fetched_at_utc"]).alias("src"),
                    "tgt.coord_key = src.coord_key AND tgt.fetched_at_utc = src.fetched_at_utc",
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            bronze_df.write.format("delta").mode("overwrite").saveAsTable(target_table)
    elif target_path:
        if DeltaTable.isDeltaTable(spark, target_path):
            delta_tbl = DeltaTable.forPath(spark, target_path)
            (
                delta_tbl.alias("tgt")
                .merge(
                    bronze_df.dropDuplicates(["coord_key", "fetched_at_utc"]).alias("src"),
                    "tgt.coord_key = src.coord_key AND tgt.fetched_at_utc = src.fetched_at_utc",
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            bronze_df.write.format("delta").mode("overwrite").save(target_path)

    return bronze_df


def main() -> None:
    parser = argparse.ArgumentParser(description="GeoPulse Bronze Layer Ingestion")
    parser.add_argument("--engine", choices=["local", "spark"], default="local")
    parser.add_argument("--include-samples", action="store_true")
    args = parser.parse_args()

    if args.engine == "local":
        print(run_bronze_local(include_samples=args.include_samples))
    else:
        raise RuntimeError(
            "Spark engine execution requires Databricks or a Spark+Delta runtime. "
            "Use notebooks/01_bronze_ingestion.py on Databricks or run with --engine local."
        )


if __name__ == "__main__":
    main()

