"""Load raw JSON landing zone files into the 3NF SQLite database with UPSERT deduplication."""

from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from src.ingestion.ingest import parse_usgs_geojson
from src.ingestion.utils import (
    DATA_DIR,
    LANDING_EARTHQUAKES_DIR,
    LANDING_WEATHER_DIR,
    PROJECT_ROOT,
    get_logger,
    round_coordinates,
    utc_now_iso,
)
from src.ingestion.weather_api import extract_weather_attributes

DEFAULT_DB_PATH = DATA_DIR / "geopulse.db"
CREATE_TABLES_SQL = PROJECT_ROOT / "sql" / "create_tables.sql"

logger = get_logger(__name__)


def extract_region(place: Optional[str]) -> str:
    """Derive a clean region/state/country label from a USGS place string."""
    if not place or not isinstance(place, str):
        return "Unknown"
    cleaned = place.strip()
    if "," in cleaned:
        return cleaned.split(",")[-1].strip() or "Unknown"
    if " of " in cleaned:
        return cleaned.split(" of ", 1)[-1].strip() or "Unknown"
    return cleaned


def normalize_utc_timestamp(ts_str: Optional[str]) -> Optional[str]:
    """Normalize ISO timestamp strings (e.g. '2026-11-27T12:15') into 'YYYY-MM-DDTHH:MM:SSZ'."""
    if not ts_str or not isinstance(ts_str, str):
        return None
    raw = ts_str.strip()
    if raw.endswith("Z"):
        raw = raw[:-1]
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(raw, fmt).replace(tzinfo=timezone.utc)
            return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            continue
    return None


def parse_time_parts(timestamp_utc: str) -> Dict[str, Any]:
    """Decompose an ISO-8601 UTC timestamp into normalized calendar and clock fields."""
    dt = datetime.strptime(timestamp_utc, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    return {
        "timestamp_utc": timestamp_utc,
        "date_utc": dt.strftime("%Y-%m-%d"),
        "year": dt.year,
        "month": dt.month,
        "day": dt.day,
        "hour": dt.hour,
        "minute": dt.minute,
        "day_of_week": dt.strftime("%A"),
        "is_weekend": 1 if dt.weekday() >= 5 else 0,
    }


def classify_magnitude(magnitude: Optional[float]) -> Tuple[str, Optional[float], Optional[float], str]:
    """Map numeric magnitude into a standard USGS severity category."""
    if magnitude is None:
        return ("Unknown", None, None, "Magnitude not yet determined")
    if magnitude < 2.0:
        return ("Micro", -2.0, 1.99, "Microearthquake, rarely felt")
    if magnitude < 4.0:
        return ("Minor", 2.0, 3.99, "Often felt, rarely causes damage")
    if magnitude < 5.0:
        return ("Light", 4.0, 4.99, "Noticeable shaking, minimal damage")
    if magnitude < 6.0:
        return ("Moderate", 5.0, 5.99, "Moderate shaking, potential damage to weak structures")
    if magnitude < 7.0:
        return ("Strong", 6.0, 6.99, "Strong shaking, destructive in populated areas")
    if magnitude < 8.0:
        return ("Major", 7.0, 7.99, "Major earthquake, serious damage over large areas")
    return ("Great", 8.0, 10.5, "Great earthquake, severe widespread devastation")


def decode_wmo_weather_code(code: Optional[int]) -> str:
    """Convert WMO weather interpretation code into a human-readable label."""
    if code is None:
        return "Unknown"
    mapping = {
        0: "Clear sky",
        1: "Mainly clear",
        2: "Partly cloudy",
        3: "Overcast",
        45: "Fog",
        48: "Depositing rime fog",
        51: "Light drizzle",
        53: "Moderate drizzle",
        55: "Dense drizzle",
        61: "Slight rain",
        63: "Moderate rain",
        65: "Heavy rain",
        71: "Slight snow",
        73: "Moderate snow",
        75: "Heavy snow",
        80: "Slight rain showers",
        81: "Moderate rain showers",
        82: "Violent rain showers",
        95: "Thunderstorm",
        96: "Thunderstorm with slight hail",
        99: "Thunderstorm with heavy hail",
    }
    return mapping.get(code, f"WMO Code {code}")


def init_database(db_path: Path = DEFAULT_DB_PATH, ddl_path: Path = CREATE_TABLES_SQL) -> sqlite3.Connection:
    """Create database file (if absent) and execute DDL scripts."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    with ddl_path.open("r", encoding="utf-8") as fh:
        conn.executescript(fh.read())
    conn.commit()
    return conn


def _get_or_create_location(
    conn: sqlite3.Connection,
    latitude: float,
    longitude: float,
    place: Optional[str] = None,
    coord_precision: int = 2,
) -> int:
    r_lat, r_lon = round_coordinates(latitude, longitude, precision=coord_precision)
    region = extract_region(place) if place else None
    conn.execute(
        """
        INSERT INTO locations (
            latitude, longitude, rounded_latitude, rounded_longitude, place_description, region
        )
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(latitude, longitude) DO UPDATE SET
            place_description = COALESCE(excluded.place_description, locations.place_description),
            region = COALESCE(excluded.region, locations.region)
        """,
        (latitude, longitude, r_lat, r_lon, place, region),
    )
    row = conn.execute(
        "SELECT location_id FROM locations WHERE latitude = ? AND longitude = ?",
        (latitude, longitude),
    ).fetchone()
    return int(row["location_id"])


def _get_or_create_time(conn: sqlite3.Connection, timestamp_utc: str) -> int:
    parts = parse_time_parts(timestamp_utc)
    conn.execute(
        """
        INSERT INTO time_records (
            timestamp_utc, date_utc, year, month, day, hour, minute, day_of_week, is_weekend
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(timestamp_utc) DO NOTHING
        """,
        (
            parts["timestamp_utc"],
            parts["date_utc"],
            parts["year"],
            parts["month"],
            parts["day"],
            parts["hour"],
            parts["minute"],
            parts["day_of_week"],
            parts["is_weekend"],
        ),
    )
    row = conn.execute(
        "SELECT time_id FROM time_records WHERE timestamp_utc = ?",
        (timestamp_utc,),
    ).fetchone()
    return int(row["time_id"])


def upsert_earthquakes_3nf(
    conn: sqlite3.Connection,
    earthquakes: List[Dict[str, Any]],
    coord_precision: int = 2,
) -> Dict[str, int]:
    """Upsert parsed earthquake records into 3NF tables, handling duplicates and updates."""
    stats = {"inserted": 0, "updated": 0, "skipped_invalid": 0, "skipped_stale": 0}

    for eq in earthquakes:
        eq_id = eq.get("earthquake_id")
        lat = eq.get("latitude")
        lon = eq.get("longitude")
        event_ts = normalize_utc_timestamp(eq.get("event_timestamp_utc"))

        if not eq_id or lat is None or lon is None or event_ts is None:
            stats["skipped_invalid"] += 1
            continue
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            stats["skipped_invalid"] += 1
            continue

        loc_id = _get_or_create_location(
            conn,
            latitude=lat,
            longitude=lon,
            place=eq.get("place"),
            coord_precision=coord_precision,
        )
        time_id = _get_or_create_time(conn, event_ts)

        existing = conn.execute(
            "SELECT updated_at_utc FROM earthquakes WHERE earthquake_id = ?",
            (eq_id,),
        ).fetchone()

        updated_ts = normalize_utc_timestamp(eq.get("updated_timestamp_utc"))
        ingested_ts = normalize_utc_timestamp(eq.get("ingested_at_utc")) or utc_now_iso()
        tsunami_flag = 1 if eq.get("tsunami") == 1 else 0

        if existing is not None:
            existing_updated = existing["updated_at_utc"]
            if existing_updated and updated_ts and updated_ts < existing_updated:
                stats["skipped_stale"] += 1
                continue

        conn.execute(
            """
            INSERT INTO earthquakes (
                earthquake_id, location_id, time_id, magnitude, mag_type,
                depth_km, tsunami_flag, alert_level, significance, status,
                event_url, updated_at_utc, ingested_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(earthquake_id) DO UPDATE SET
                location_id = excluded.location_id,
                time_id = excluded.time_id,
                magnitude = excluded.magnitude,
                mag_type = excluded.mag_type,
                depth_km = excluded.depth_km,
                tsunami_flag = excluded.tsunami_flag,
                alert_level = excluded.alert_level,
                significance = excluded.significance,
                status = excluded.status,
                event_url = excluded.event_url,
                updated_at_utc = excluded.updated_at_utc,
                ingested_at_utc = excluded.ingested_at_utc
            WHERE excluded.updated_at_utc IS NULL
               OR earthquakes.updated_at_utc IS NULL
               OR excluded.updated_at_utc >= earthquakes.updated_at_utc
            """,
            (
                eq_id,
                loc_id,
                time_id,
                eq.get("magnitude"),
                eq.get("mag_type"),
                eq.get("depth_km"),
                tsunami_flag,
                eq.get("alert"),
                eq.get("significance"),
                eq.get("status"),
                eq.get("event_url"),
                updated_ts,
                ingested_ts,
            ),
        )

        if existing is None:
            stats["inserted"] += 1
        else:
            stats["updated"] += 1

    conn.commit()
    return stats


def upsert_weather_3nf(
    conn: sqlite3.Connection,
    weather_records: List[Dict[str, Any]],
    coord_precision: int = 2,
) -> Dict[str, int]:
    """Upsert weather observations into 3NF tables keyed by rounded location & time."""
    stats = {"upserted": 0, "skipped_invalid": 0}

    for rec in weather_records:
        r_lat = rec.get("requested_latitude")
        r_lon = rec.get("requested_longitude")
        raw_resp = rec.get("raw_response") or {}
        parsed = extract_weather_attributes(raw_resp)
        obs_ts = normalize_utc_timestamp(parsed.get("observation_time_utc")) or normalize_utc_timestamp(
            rec.get("fetched_at_utc")
        )
        fetched_ts = normalize_utc_timestamp(rec.get("fetched_at_utc")) or utc_now_iso()

        if r_lat is None or r_lon is None or obs_ts is None:
            stats["skipped_invalid"] += 1
            continue

        loc_id = _get_or_create_location(
            conn,
            latitude=float(r_lat),
            longitude=float(r_lon),
            place=None,
            coord_precision=coord_precision,
        )
        time_id = _get_or_create_time(conn, obs_ts)

        conn.execute(
            """
            INSERT INTO weather_observations (
                location_id, time_id, temperature_c, relative_humidity_pct,
                wind_speed_kmh, wind_direction_deg, surface_pressure_hpa,
                precipitation_mm, weather_code, is_day, fetched_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(location_id, time_id) DO UPDATE SET
                temperature_c = excluded.temperature_c,
                relative_humidity_pct = excluded.relative_humidity_pct,
                wind_speed_kmh = excluded.wind_speed_kmh,
                wind_direction_deg = excluded.wind_direction_deg,
                surface_pressure_hpa = excluded.surface_pressure_hpa,
                precipitation_mm = excluded.precipitation_mm,
                weather_code = excluded.weather_code,
                is_day = excluded.is_day,
                fetched_at_utc = excluded.fetched_at_utc
            """,
            (
                loc_id,
                time_id,
                parsed.get("temperature_c"),
                parsed.get("relative_humidity_pct"),
                parsed.get("wind_speed_kmh"),
                parsed.get("wind_direction_deg"),
                parsed.get("surface_pressure_hpa"),
                parsed.get("precipitation_mm"),
                parsed.get("weather_code"),
                parsed.get("is_day"),
                fetched_ts,
            ),
        )
        stats["upserted"] += 1

    conn.commit()
    return stats


def _band_temperature(temp_c: Optional[float]) -> str:
    if temp_c is None:
        return "Unknown"
    if temp_c < 0:
        return "Freezing (<0°C)"
    if temp_c < 15:
        return "Cool (0-15°C)"
    if temp_c < 25:
        return "Mild (15-25°C)"
    return "Warm (>=25°C)"


def _band_wind(wind_kmh: Optional[float]) -> str:
    if wind_kmh is None:
        return "Unknown"
    if wind_kmh < 10:
        return "Calm (<10 km/h)"
    if wind_kmh < 25:
        return "Breezy (10-25 km/h)"
    if wind_kmh < 50:
        return "Windy (25-50 km/h)"
    return "High Wind (>=50 km/h)"


def _band_humidity(humidity_pct: Optional[float]) -> str:
    if humidity_pct is None:
        return "Unknown"
    if humidity_pct < 30:
        return "Dry (<30%)"
    if humidity_pct < 70:
        return "Moderate (30-70%)"
    return "Humid (>=70%)"


def populate_star_schema_from_3nf(conn: sqlite3.Connection) -> int:
    """Populate Gold Star Schema tables from the normalized 3NF tables."""
    for mag_val in [None, 1.0, 3.0, 4.5, 5.5, 6.5, 7.5, 8.5]:
        cat, min_m, max_m, desc = classify_magnitude(mag_val)
        conn.execute(
            """
            INSERT INTO DimMagnitude (magnitude_category, min_magnitude, max_magnitude, severity_description)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(magnitude_category) DO NOTHING
            """,
            (cat, min_m, max_m, desc),
        )

    rows = conn.execute(
        """
        SELECT
            e.earthquake_id,
            e.magnitude,
            e.depth_km,
            e.significance,
            e.tsunami_flag,
            e.alert_level,
            e.status,
            e.event_url,
            e.updated_at_utc,
            e.ingested_at_utc,
            l.location_id,
            l.latitude,
            l.longitude,
            l.rounded_latitude,
            l.rounded_longitude,
            l.place_description,
            l.region,
            t.timestamp_utc AS event_timestamp_utc,
            t.date_utc,
            t.year,
            t.month,
            t.day,
            t.hour,
            t.minute,
            t.day_of_week,
            t.is_weekend,
            w.temperature_c,
            w.relative_humidity_pct,
            w.wind_speed_kmh,
            w.wind_direction_deg,
            w.surface_pressure_hpa,
            w.precipitation_mm,
            w.weather_code,
            w.is_day
        FROM earthquakes e
        JOIN locations l ON e.location_id = l.location_id
        JOIN time_records t ON e.time_id = t.time_id
        LEFT JOIN locations wl
            ON wl.latitude = l.rounded_latitude AND wl.longitude = l.rounded_longitude
        LEFT JOIN weather_observations w
            ON w.weather_id = (
                SELECT w2.weather_id
                FROM weather_observations w2
                WHERE w2.location_id = wl.location_id
                ORDER BY w2.fetched_at_utc DESC
                LIMIT 1
            )
        """
    ).fetchall()

    upserted_facts = 0
    for r in rows:
        conn.execute(
            """
            INSERT INTO DimLocation (
                location_id, latitude, longitude, rounded_latitude, rounded_longitude, place_description, region
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(location_id) DO UPDATE SET
                place_description = COALESCE(excluded.place_description, DimLocation.place_description),
                region = COALESCE(excluded.region, DimLocation.region)
            """,
            (
                r["location_id"],
                r["latitude"],
                r["longitude"],
                r["rounded_latitude"],
                r["rounded_longitude"],
                r["place_description"],
                r["region"],
            ),
        )
        loc_sk = conn.execute(
            "SELECT location_sk FROM DimLocation WHERE location_id = ?",
            (r["location_id"],),
        ).fetchone()["location_sk"]

        dt = datetime.strptime(r["date_utc"], "%Y-%m-%d")
        date_sk = int(dt.strftime("%Y%m%d"))
        quarter = (dt.month - 1) // 3 + 1
        conn.execute(
            """
            INSERT INTO DimDate (
                date_sk, full_date, year, quarter, month, month_name,
                day_of_month, day_of_week, day_name, is_weekend
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(date_sk) DO NOTHING
            """,
            (
                date_sk,
                r["date_utc"],
                r["year"],
                quarter,
                r["month"],
                dt.strftime("%B"),
                r["day"],
                dt.weekday(),
                r["day_of_week"],
                r["is_weekend"],
            ),
        )

        time_sk = r["hour"] * 100 + r["minute"]
        time_utc_str = f"{r['hour']:02d}:{r['minute']:02d}:00"
        if r["hour"] < 6:
            bucket = "Night (00-05)"
        elif r["hour"] < 12:
            bucket = "Morning (06-11)"
        elif r["hour"] < 18:
            bucket = "Afternoon (12-17)"
        else:
            bucket = "Evening (18-23)"

        conn.execute(
            """
            INSERT INTO DimTime (time_sk, time_utc, hour_24, minute, time_of_day_bucket)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(time_sk) DO NOTHING
            """,
            (time_sk, time_utc_str, r["hour"], r["minute"], bucket),
        )

        mag_cat, _, _, _ = classify_magnitude(r["magnitude"])
        mag_sk = conn.execute(
            "SELECT magnitude_sk FROM DimMagnitude WHERE magnitude_category = ?",
            (mag_cat,),
        ).fetchone()["magnitude_sk"]

        w_code = r["weather_code"]
        w_cond = decode_wmo_weather_code(w_code)
        t_band = _band_temperature(r["temperature_c"])
        w_band = _band_wind(r["wind_speed_kmh"])
        h_band = _band_humidity(r["relative_humidity_pct"])
        conn.execute(
            """
            INSERT INTO DimWeather (weather_code, weather_condition, temperature_band, wind_category, humidity_band)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(weather_code, temperature_band, wind_category, humidity_band) DO NOTHING
            """,
            (w_code, w_cond, t_band, w_band, h_band),
        )
        weather_sk = conn.execute(
            """
            SELECT weather_sk FROM DimWeather
            WHERE weather_code IS ?
              AND temperature_band = ?
              AND wind_category = ?
              AND humidity_band = ?
            """,
            (w_code, t_band, w_band, h_band),
        ).fetchone()["weather_sk"]

        conn.execute(
            """
            INSERT INTO FactEarthquakeWeather (
                earthquake_id, location_sk, date_sk, time_sk, magnitude_sk, weather_sk,
                magnitude, depth_km, significance, tsunami_flag,
                temperature_c, relative_humidity_pct, wind_speed_kmh, wind_direction_deg,
                surface_pressure_hpa, precipitation_mm, is_day,
                alert_level, status, event_url, event_timestamp_utc, updated_at_utc, ingested_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(earthquake_id) DO UPDATE SET
                location_sk = excluded.location_sk,
                date_sk = excluded.date_sk,
                time_sk = excluded.time_sk,
                magnitude_sk = excluded.magnitude_sk,
                weather_sk = excluded.weather_sk,
                magnitude = excluded.magnitude,
                depth_km = excluded.depth_km,
                significance = excluded.significance,
                tsunami_flag = excluded.tsunami_flag,
                temperature_c = excluded.temperature_c,
                relative_humidity_pct = excluded.relative_humidity_pct,
                wind_speed_kmh = excluded.wind_speed_kmh,
                wind_direction_deg = excluded.wind_direction_deg,
                surface_pressure_hpa = excluded.surface_pressure_hpa,
                precipitation_mm = excluded.precipitation_mm,
                is_day = excluded.is_day,
                alert_level = excluded.alert_level,
                status = excluded.status,
                event_url = excluded.event_url,
                event_timestamp_utc = excluded.event_timestamp_utc,
                updated_at_utc = excluded.updated_at_utc,
                ingested_at_utc = excluded.ingested_at_utc
            """,
            (
                r["earthquake_id"],
                loc_sk,
                date_sk,
                time_sk,
                mag_sk,
                weather_sk,
                r["magnitude"],
                r["depth_km"],
                r["significance"],
                r["tsunami_flag"],
                r["temperature_c"],
                r["relative_humidity_pct"],
                r["wind_speed_kmh"],
                r["wind_direction_deg"],
                r["surface_pressure_hpa"],
                r["precipitation_mm"],
                r["is_day"],
                r["alert_level"],
                r["status"],
                r["event_url"],
                r["event_timestamp_utc"],
                r["updated_at_utc"],
                r["ingested_at_utc"],
            ),
        )
        upserted_facts += 1

    conn.commit()
    return upserted_facts


def load_landing_zone_to_db(
    db_path: Path = DEFAULT_DB_PATH,
    earthquakes_dir: Path = LANDING_EARTHQUAKES_DIR,
    weather_dir: Path = LANDING_WEATHER_DIR,
    include_samples: bool = False,
) -> Dict[str, Any]:
    """Load landing zone JSON files into 3NF tables and refresh Star Schema tables."""
    conn = init_database(db_path=db_path)

    eq_pattern = "*.json" if include_samples else "earthquakes_*.json"
    wx_pattern = "*.json" if include_samples else "weather_*.json"

    eq_files = sorted(earthquakes_dir.glob(eq_pattern))
    wx_files = sorted(weather_dir.glob(wx_pattern))

    total_eq_stats = {"inserted": 0, "updated": 0, "skipped_invalid": 0, "skipped_stale": 0}
    total_wx_stats = {"upserted": 0, "skipped_invalid": 0}

    for eq_file in eq_files:
        with eq_file.open("r", encoding="utf-8") as fh:
            raw_geojson = json.load(fh)
        parsed = parse_usgs_geojson(raw_geojson)
        stats = upsert_earthquakes_3nf(conn, parsed)
        for k in total_eq_stats:
            total_eq_stats[k] += stats[k]

    for wx_file in wx_files:
        with wx_file.open("r", encoding="utf-8") as fh:
            raw_bundle = json.load(fh)
        records = raw_bundle.get("records", [])
        stats = upsert_weather_3nf(conn, records)
        for k in total_wx_stats:
            total_wx_stats[k] += stats[k]

    fact_rows = populate_star_schema_from_3nf(conn)
    conn.close()

    summary = {
        "database": str(db_path),
        "earthquake_files_processed": len(eq_files),
        "weather_files_processed": len(wx_files),
        "earthquakes_3nf": total_eq_stats,
        "weather_3nf": total_wx_stats,
        "star_schema_fact_rows": fact_rows,
    }
    logger.info("Database load summary: %s", summary)
    return summary


def main() -> None:
    """CLI entrypoint to load landing zone JSON files into SQLite 3NF + Star Schema."""
    parser = argparse.ArgumentParser(description="Load GeoPulse raw JSON into 3NF & Star Schema DB")
    parser.add_argument("--db-path", type=Path, default=DEFAULT_DB_PATH, help="Path to SQLite database")
    parser.add_argument("--include-samples", action="store_true", help="Also load sample_*.json fixtures")
    args = parser.parse_args()

    result = load_landing_zone_to_db(db_path=args.db_path, include_samples=args.include_samples)
    print(result)


if __name__ == "__main__":
    main()

