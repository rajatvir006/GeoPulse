"""USGS Earthquake GeoJSON ingestion and Open-Meteo weather enrichment orchestrator."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests

from src.ingestion.utils import (
    LANDING_EARTHQUAKES_DIR,
    LANDING_WEATHER_DIR,
    epoch_ms_to_iso_utc,
    fetch_json_with_retry,
    get_logger,
    round_coordinates,
    safe_float,
    safe_int,
    save_raw_json,
    utc_file_timestamp,
    utc_now_iso,
)
from src.ingestion.weather_api import fetch_weather_batch, save_weather_landing_file

USGS_ALL_DAY_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson"

logger = get_logger(__name__)


def parse_earthquake_feature(feature: Dict[str, Any], ingested_at_utc: Optional[str] = None) -> Dict[str, Any]:
    """Extract normalized fields from a single USGS GeoJSON Feature safely."""
    properties = feature.get("properties") or {}
    geometry = feature.get("geometry") or {}
    coords = geometry.get("coordinates") or []

    longitude = safe_float(coords[0]) if len(coords) > 0 else None
    latitude = safe_float(coords[1]) if len(coords) > 1 else None
    depth_km = safe_float(coords[2]) if len(coords) > 2 else None

    event_time_ms = safe_int(properties.get("time"))
    updated_time_ms = safe_int(properties.get("updated"))

    return {
        "earthquake_id": feature.get("id"),
        "magnitude": safe_float(properties.get("mag")),
        "mag_type": properties.get("magType"),
        "place": properties.get("place"),
        "event_time_ms": event_time_ms,
        "event_timestamp_utc": epoch_ms_to_iso_utc(event_time_ms),
        "updated_time_ms": updated_time_ms,
        "updated_timestamp_utc": epoch_ms_to_iso_utc(updated_time_ms),
        "longitude": longitude,
        "latitude": latitude,
        "depth_km": depth_km,
        "tsunami": safe_int(properties.get("tsunami")),
        "alert": properties.get("alert"),
        "significance": safe_int(properties.get("sig")),
        "status": properties.get("status"),
        "event_url": properties.get("url"),
        "ingested_at_utc": ingested_at_utc or utc_now_iso(),
    }


def parse_usgs_geojson(raw_geojson: Dict[str, Any], ingested_at_utc: Optional[str] = None) -> List[Dict[str, Any]]:
    """Parse all GeoJSON features from a USGS feed payload."""
    features = raw_geojson.get("features")
    if not isinstance(features, list):
        raise ValueError("Invalid USGS GeoJSON payload: 'features' must be a list.")

    ingest_ts = ingested_at_utc or utc_now_iso()
    return [parse_earthquake_feature(feature, ingested_at_utc=ingest_ts) for feature in features]


def fetch_usgs_earthquakes(
    feed_url: str = USGS_ALL_DAY_URL,
    timeout: int = 15,
    max_retries: int = 3,
    session: Optional[requests.Session] = None,
) -> Dict[str, Any]:
    """Fetch live GeoJSON earthquake feed from the USGS API."""
    logger.info("Fetching live USGS earthquake feed from %s", feed_url)
    payload = fetch_json_with_retry(
        url=feed_url,
        timeout=timeout,
        max_retries=max_retries,
        session=session,
        logger=logger,
    )
    if "features" not in payload or not isinstance(payload["features"], list):
        raise ValueError("USGS response missing valid 'features' array.")
    logger.info("Fetched %d earthquake features from USGS.", len(payload["features"]))
    return payload


def run_ingestion(
    feed_url: str = USGS_ALL_DAY_URL,
    earthquakes_dir: Path = LANDING_EARTHQUAKES_DIR,
    weather_dir: Path = LANDING_WEATHER_DIR,
    coord_precision: int = 2,
    request_delay_sec: float = 0.05,
    limit: Optional[int] = None,
    timeout: int = 15,
) -> Dict[str, Any]:
    """Execute end-to-end live ingestion for USGS earthquakes and Open-Meteo weather.

    Preserves full raw JSON responses in timestamped landing zone files.
    """
    run_ts = utc_file_timestamp()
    ingested_at = utc_now_iso()

    raw_usgs = fetch_usgs_earthquakes(feed_url=feed_url, timeout=timeout)
    eq_file = save_raw_json(raw_usgs, directory=earthquakes_dir, prefix="earthquakes", timestamp=run_ts)
    logger.info("Saved raw USGS GeoJSON to %s", eq_file)

    parsed_earthquakes = parse_usgs_geojson(raw_usgs, ingested_at_utc=ingested_at)
    if limit is not None and limit > 0:
        parsed_earthquakes = parsed_earthquakes[:limit]

    coords = [(eq.get("latitude"), eq.get("longitude")) for eq in parsed_earthquakes]
    weather_cache, raw_weather_records = fetch_weather_batch(
        coordinates=coords,
        coord_precision=coord_precision,
        request_delay_sec=request_delay_sec,
        timeout=timeout,
    )
    weather_file = save_weather_landing_file(
        raw_weather_records,
        output_dir=weather_dir,
        timestamp=run_ts,
    )

    enriched_count = 0
    for eq in parsed_earthquakes:
        lat, lon = eq.get("latitude"), eq.get("longitude")
        if lat is not None and lon is not None:
            key = round_coordinates(lat, lon, precision=coord_precision)
            if key in weather_cache:
                enriched_count += 1

    summary = {
        "run_timestamp": run_ts,
        "ingested_at_utc": ingested_at,
        "earthquake_count": len(parsed_earthquakes),
        "unique_weather_locations": len(weather_cache),
        "enriched_earthquake_count": enriched_count,
        "earthquakes_raw_file": str(eq_file),
        "weather_raw_file": str(weather_file),
    }
    logger.info("Ingestion complete: %s", summary)
    return summary


def main() -> None:
    """CLI entrypoint for running live earthquake & weather ingestion."""
    parser = argparse.ArgumentParser(description="GeoPulse Live API Ingestion Pipeline")
    parser.add_argument("--feed-url", default=USGS_ALL_DAY_URL, help="USGS GeoJSON feed URL")
    parser.add_argument("--coord-precision", type=int, default=2, help="Coordinate rounding decimal places")
    parser.add_argument("--delay", type=float, default=0.05, help="Delay between Open-Meteo requests (sec)")
    parser.add_argument("--limit", type=int, default=None, help="Optional limit on earthquake count for weather calls")
    parser.add_argument("--timeout", type=int, default=15, help="HTTP request timeout in seconds")
    args = parser.parse_args()

    result = run_ingestion(
        feed_url=args.feed_url,
        coord_precision=args.coord_precision,
        request_delay_sec=args.delay,
        limit=args.limit,
        timeout=args.timeout,
    )
    print(result)


if __name__ == "__main__":
    main()

