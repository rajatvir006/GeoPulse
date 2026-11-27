"""Unit tests for 3NF loading, deduplication, Medallion layers, Star Schema, and Data Quality."""

from __future__ import annotations

import json
import py_compile
from pathlib import Path

import pandas as pd

from src.database.load_data import init_database, populate_star_schema_from_3nf, upsert_earthquakes_3nf, upsert_weather_3nf
from src.processing.bronze import run_bronze_local
from src.processing.gold import build_gold_star_schema_local, run_gold_local
from src.processing.silver import run_silver_local, transform_bronze_to_silver_local
from src.processing.validation import validate_records_dataframe

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_EQ_PATH = PROJECT_ROOT / "landing_zone" / "earthquakes" / "sample_earthquakes.json"
SAMPLE_WX_PATH = PROJECT_ROOT / "landing_zone" / "weather" / "sample_weather.json"


def test_3nf_upsert_deduplication_and_stale_revision_protection(tmp_path: Path):
    db_path = tmp_path / "test_geopulse.db"
    conn = init_database(db_path=db_path)

    initial = [
        {
            "earthquake_id": "eq_dup_001",
            "latitude": 38.82,
            "longitude": -122.76,
            "place": "4 km W of Cobb, CA",
            "event_timestamp_utc": "2026-11-27T10:00:00Z",
            "updated_timestamp_utc": "2026-11-27T10:05:00Z",
            "magnitude": 2.1,
            "mag_type": "ml",
            "depth_km": 4.5,
            "tsunami": 0,
            "alert": None,
            "significance": 68,
            "status": "automatic",
            "event_url": "https://example.com/eq1",
            "ingested_at_utc": "2026-11-27T10:06:00Z",
        }
    ]
    res1 = upsert_earthquakes_3nf(conn, initial)
    assert res1["inserted"] == 1

    # Newer revision arrives: magnitude revised to 2.5 and status reviewed
    newer = [
        {
            **initial[0],
            "magnitude": 2.5,
            "status": "reviewed",
            "updated_timestamp_utc": "2026-11-27T10:20:00Z",
        }
    ]
    res2 = upsert_earthquakes_3nf(conn, newer)
    assert res2["updated"] == 1

    # Stale older revision arrives: must be ignored
    stale = [
        {
            **initial[0],
            "magnitude": 1.8,
            "updated_timestamp_utc": "2026-11-27T10:01:00Z",
        }
    ]
    res3 = upsert_earthquakes_3nf(conn, stale)
    assert res3["skipped_stale"] == 1

    row = conn.execute(
        "SELECT magnitude, status FROM earthquakes WHERE earthquake_id = 'eq_dup_001'"
    ).fetchone()
    assert row["magnitude"] == 2.5
    assert row["status"] == "reviewed"
    assert conn.execute("SELECT COUNT(*) FROM earthquakes").fetchone()[0] == 1
    conn.close()


def test_weather_3nf_and_star_schema_population(tmp_path: Path):
    db_path = tmp_path / "test_star.db"
    conn = init_database(db_path=db_path)

    with SAMPLE_WX_PATH.open("r", encoding="utf-8") as fh:
        wx_bundle = json.load(fh)

    eq_list = [
        {
            "earthquake_id": "eq_sample_1",
            "latitude": wx_bundle["records"][0]["requested_latitude"],
            "longitude": wx_bundle["records"][0]["requested_longitude"],
            "place": "Test Region, CA",
            "event_timestamp_utc": "2026-11-27T12:00:00Z",
            "updated_timestamp_utc": "2026-11-27T12:10:00Z",
            "magnitude": 4.6,
            "mag_type": "mw",
            "depth_km": 12.3,
            "tsunami": 1,
            "alert": "green",
            "significance": 320,
            "status": "reviewed",
            "event_url": "https://example.com/1",
            "ingested_at_utc": "2026-11-27T12:15:00Z",
        }
    ]

    upsert_earthquakes_3nf(conn, eq_list)
    wx_stats = upsert_weather_3nf(conn, wx_bundle["records"])
    assert wx_stats["upserted"] == len(wx_bundle["records"])

    fact_count = populate_star_schema_from_3nf(conn)
    assert fact_count == 1
    fact_row = conn.execute("SELECT * FROM FactEarthquakeWeather").fetchone()
    assert fact_row["earthquake_id"] == "eq_sample_1"
    assert fact_row["tsunami_flag"] == 1
    assert fact_row["temperature_c"] is not None
    conn.close()


def test_data_quality_validation_quarantines_invalid_and_deduplicates(tmp_path: Path):
    df = pd.DataFrame(
        [
            {
                "earthquake_id": "eq_good_1",
                "latitude": 35.0,
                "longitude": -118.0,
                "magnitude": 3.2,
                "depth_km": 10.0,
                "temperature_c": 22.0,
                "relative_humidity_pct": 45.0,
                "wind_speed_kmh": 12.0,
                "surface_pressure_hpa": 1012.0,
                "updated_time_ms": 1000,
                "ingested_at_utc": "2026-11-27T10:00:00Z",
            },
            {
                "earthquake_id": "eq_good_1",  # duplicate older revision
                "latitude": 35.0,
                "longitude": -118.0,
                "magnitude": 3.0,
                "depth_km": 10.0,
                "temperature_c": 22.0,
                "relative_humidity_pct": 45.0,
                "wind_speed_kmh": 12.0,
                "surface_pressure_hpa": 1012.0,
                "updated_time_ms": 900,
                "ingested_at_utc": "2026-11-27T09:50:00Z",
            },
            {
                "earthquake_id": None,  # invalid null ID
                "latitude": 35.0,
                "longitude": -118.0,
                "magnitude": 2.0,
                "depth_km": 5.0,
                "temperature_c": 20.0,
                "relative_humidity_pct": 50.0,
                "wind_speed_kmh": 5.0,
                "surface_pressure_hpa": 1010.0,
                "updated_time_ms": 1000,
                "ingested_at_utc": "2026-11-27T10:00:00Z",
            },
            {
                "earthquake_id": "eq_bad_coords",
                "latitude": 120.0,  # out of bounds
                "longitude": -190.0,  # out of bounds
                "magnitude": 15.0,  # out of bounds
                "depth_km": 1500.0,  # out of bounds
                "temperature_c": 120.0,  # out of bounds
                "relative_humidity_pct": 150.0,  # out of bounds
                "wind_speed_kmh": -5.0,  # out of bounds
                "surface_pressure_hpa": 200.0,  # out of bounds
                "updated_time_ms": 1000,
                "ingested_at_utc": "2026-11-27T10:00:00Z",
            },
        ]
    )

    valid_df, quarantined_df, report = validate_records_dataframe(df, report_dir=tmp_path, save_report=True)
    assert len(valid_df) == 1
    assert valid_df.iloc[0]["magnitude"] == 3.2  # kept newer revision
    assert len(quarantined_df) == 2
    assert report["duplicate_ids_removed"] == 1
    assert Path(report["report_path"]).exists()


def test_end_to_end_local_medallion_and_star_schema_on_samples(tmp_path: Path):
    eq_land = tmp_path / "landing" / "earthquakes"
    wx_land = tmp_path / "landing" / "weather"
    eq_land.mkdir(parents=True)
    wx_land.mkdir(parents=True)
    (eq_land / "sample_earthquakes.json").write_text(SAMPLE_EQ_PATH.read_text(encoding="utf-8"), encoding="utf-8")
    (wx_land / "sample_weather.json").write_text(SAMPLE_WX_PATH.read_text(encoding="utf-8"), encoding="utf-8")

    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"

    bronze_res = run_bronze_local(
        earthquakes_dir=eq_land,
        weather_dir=wx_land,
        output_dir=bronze_dir,
        include_samples=True,
    )
    assert bronze_res["bronze_earthquakes_rows"] == 5

    silver_res = run_silver_local(bronze_dir=bronze_dir, silver_dir=silver_dir)
    assert silver_res["silver_valid_rows"] == 5
    assert silver_res["quarantined_rows"] == 0

    gold_res = run_gold_local(silver_dir=silver_dir, gold_dir=gold_dir)
    counts = gold_res["table_row_counts"]
    assert counts["FactEarthquakeWeather"] == 5
    assert counts["DimMagnitude"] == 8
    assert counts["DimLocation"] >= 1
    assert counts["DimDate"] >= 1
    assert counts["DimTime"] >= 1
    assert counts["DimWeather"] >= 1

    # Verify schema columns of FactEarthquakeWeather
    fact_df = pd.read_parquet(gold_dir / "FactEarthquakeWeather.parquet")
    required_cols = {
        "earthquake_fact_sk",
        "earthquake_id",
        "location_sk",
        "date_sk",
        "time_sk",
        "magnitude_sk",
        "weather_sk",
        "magnitude",
        "depth_km",
        "tsunami_flag",
        "temperature_c",
    }
    assert required_cols.issubset(set(fact_df.columns))


def test_databricks_notebooks_and_spark_modules_compile():
    files_to_compile = [
        PROJECT_ROOT / "src" / "processing" / "bronze.py",
        PROJECT_ROOT / "src" / "processing" / "silver.py",
        PROJECT_ROOT / "src" / "processing" / "gold.py",
        PROJECT_ROOT / "src" / "processing" / "validation.py",
        PROJECT_ROOT / "notebooks" / "01_bronze_ingestion.py",
        PROJECT_ROOT / "notebooks" / "02_silver_transformation.py",
        PROJECT_ROOT / "notebooks" / "03_gold_star_schema.py",
        PROJECT_ROOT / "notebooks" / "04_analytics.py",
    ]
    for fpath in files_to_compile:
        py_compile.compile(str(fpath), doraise=True)

