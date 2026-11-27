"""Open-Meteo weather API client with coordinate caching and raw landing storage."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import requests

from src.ingestion.utils import (
    LANDING_WEATHER_DIR,
    fetch_json_with_retry,
    get_logger,
    round_coordinates,
    safe_float,
    safe_int,
    save_raw_json,
    utc_file_timestamp,
    utc_now_iso,
)

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_WEATHER_VARIABLES = (
    "temperature_2m,"
    "relative_humidity_2m,"
    "wind_speed_10m,"
    "wind_direction_10m,"
    "surface_pressure,"
    "precipitation,"
    "weather_code,"
    "is_day"
)

logger = get_logger(__name__)


def build_weather_params(latitude: float, longitude: float) -> Dict[str, Any]:
    """Build Open-Meteo query parameters for a given coordinate pair."""
    return {
        "latitude": latitude,
        "longitude": longitude,
        "current": CURRENT_WEATHER_VARIABLES,
        "timezone": "UTC",
    }


def extract_weather_attributes(raw_weather: Dict[str, Any]) -> Dict[str, Any]:
    """Extract standardized current weather metrics from an Open-Meteo response."""
    current = raw_weather.get("current") or {}
    return {
        "observation_time_utc": current.get("time"),
        "temperature_c": safe_float(current.get("temperature_2m")),
        "relative_humidity_pct": safe_float(current.get("relative_humidity_2m")),
        "wind_speed_kmh": safe_float(current.get("wind_speed_10m")),
        "wind_direction_deg": safe_float(current.get("wind_direction_10m")),
        "surface_pressure_hpa": safe_float(current.get("surface_pressure")),
        "precipitation_mm": safe_float(current.get("precipitation")),
        "weather_code": safe_int(current.get("weather_code")),
        "is_day": safe_int(current.get("is_day")),
        "elevation_m": safe_float(raw_weather.get("elevation")),
    }


def fetch_weather_for_coordinates(
    latitude: float,
    longitude: float,
    api_url: str = OPEN_METEO_URL,
    timeout: int = 15,
    max_retries: int = 3,
    session: Optional[requests.Session] = None,
) -> Dict[str, Any]:
    """Fetch live current weather conditions from Open-Meteo for one coordinate pair."""
    params = build_weather_params(latitude, longitude)
    return fetch_json_with_retry(
        url=api_url,
        params=params,
        timeout=timeout,
        max_retries=max_retries,
        session=session,
        logger=logger,
    )


def fetch_weather_batch(
    coordinates: Iterable[Tuple[Optional[float], Optional[float]]],
    coord_precision: int = 2,
    request_delay_sec: float = 0.05,
    timeout: int = 15,
    max_retries: int = 3,
    session: Optional[requests.Session] = None,
) -> Tuple[Dict[Tuple[float, float], Dict[str, Any]], List[Dict[str, Any]]]:
    """Fetch Open-Meteo weather once per unique rounded coordinate pair.

    Returns:
        Tuple of:
          - cache mapping (rounded_lat, rounded_lon) -> parsed weather dict
          - raw_records list preserving original API payloads with metadata
    """
    cache: Dict[Tuple[float, float], Dict[str, Any]] = {}
    raw_records: List[Dict[str, Any]] = []
    http_session = session or requests.Session()

    unique_coords: List[Tuple[float, float]] = []
    seen = set()
    for lat, lon in coordinates:
        if lat is None or lon is None:
            continue
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            logger.warning("Skipping out-of-range coordinates: lat=%s, lon=%s", lat, lon)
            continue
        rounded = round_coordinates(lat, lon, precision=coord_precision)
        if rounded not in seen:
            seen.add(rounded)
            unique_coords.append(rounded)

    logger.info(
        "Fetching Open-Meteo weather for %d unique rounded coordinate pairs (precision=%d).",
        len(unique_coords),
        coord_precision,
    )

    for idx, (r_lat, r_lon) in enumerate(unique_coords):
        try:
            raw_payload = fetch_weather_for_coordinates(
                latitude=r_lat,
                longitude=r_lon,
                timeout=timeout,
                max_retries=max_retries,
                session=http_session,
            )
            fetched_at = utc_now_iso()
            parsed = extract_weather_attributes(raw_payload)
            parsed["rounded_latitude"] = r_lat
            parsed["rounded_longitude"] = r_lon
            parsed["fetched_at_utc"] = fetched_at

            cache[(r_lat, r_lon)] = parsed
            raw_records.append(
                {
                    "coord_key": f"{r_lat},{r_lon}",
                    "requested_latitude": r_lat,
                    "requested_longitude": r_lon,
                    "fetched_at_utc": fetched_at,
                    "raw_response": raw_payload,
                }
            )
        except Exception as exc:
            logger.error("Failed weather lookup for (%s, %s): %s", r_lat, r_lon, exc)

        if request_delay_sec > 0 and idx < len(unique_coords) - 1:
            time.sleep(request_delay_sec)

    return cache, raw_records


def save_weather_landing_file(
    raw_records: List[Dict[str, Any]],
    output_dir: Path = LANDING_WEATHER_DIR,
    timestamp: Optional[str] = None,
) -> Path:
    """Save raw Open-Meteo responses with batch metadata to the weather landing zone."""
    ts = timestamp or utc_file_timestamp()
    bundle = {
        "source": "open-meteo",
        "endpoint": OPEN_METEO_URL,
        "ingested_at_utc": utc_now_iso(),
        "record_count": len(raw_records),
        "records": raw_records,
    }
    output_path = save_raw_json(bundle, directory=output_dir, prefix="weather", timestamp=ts)
    logger.info("Saved %d raw weather records to %s", len(raw_records), output_path)
    return output_path

