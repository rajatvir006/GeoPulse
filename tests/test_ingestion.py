"""Unit tests for live API ingestion, error handling, retries, parsing, and caching."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests

from src.ingestion.ingest import parse_earthquake_feature, parse_usgs_geojson, run_ingestion
from src.ingestion.utils import epoch_ms_to_iso_utc, fetch_json_with_retry, round_coordinates
from src.ingestion.weather_api import extract_weather_attributes, fetch_weather_batch

SAMPLE_EQ_PATH = (
    Path(__file__).resolve().parents[1] / "landing_zone" / "earthquakes" / "sample_earthquakes.json"
)
SAMPLE_WX_PATH = (
    Path(__file__).resolve().parents[1] / "landing_zone" / "weather" / "sample_weather.json"
)


def _mock_response(status_code: int, json_data=None, headers=None, json_exc=None):
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    if json_exc is not None:
        resp.json.side_effect = json_exc
    else:
        resp.json.return_value = json_data
    if status_code >= 400:
        http_err = requests.exceptions.HTTPError(f"HTTP {status_code}", response=resp)
        resp.raise_for_status.side_effect = http_err
    else:
        resp.raise_for_status.return_value = None
    return resp


def test_parse_earthquake_feature_and_missing_values():
    feature = {
        "id": "us1000test",
        "properties": {
            "mag": None,
            "place": None,
            "time": 1700000000000,
            "updated": None,
            "tsunami": None,
            "alert": None,
            "sig": None,
            "status": "automatic",
            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us1000test",
            "magType": "ml",
        },
        "geometry": {"type": "Point", "coordinates": [-122.5, 37.8]},  # missing depth
    }
    parsed = parse_earthquake_feature(feature, ingested_at_utc="2026-01-01T00:00:00Z")
    assert parsed["earthquake_id"] == "us1000test"
    assert parsed["magnitude"] is None
    assert parsed["depth_km"] is None
    assert parsed["longitude"] == -122.5
    assert parsed["latitude"] == 37.8
    assert parsed["event_timestamp_utc"] == epoch_ms_to_iso_utc(1700000000000)
    assert parsed["updated_timestamp_utc"] is None
    assert parsed["tsunami"] is None


def test_parse_sample_earthquakes_geojson():
    with SAMPLE_EQ_PATH.open("r", encoding="utf-8") as fh:
        sample = json.load(fh)
    records = parse_usgs_geojson(sample)
    assert len(records) == len(sample["features"])
    assert all(r["earthquake_id"] for r in records)
    assert all(r["latitude"] is not None and r["longitude"] is not None for r in records)


def test_extract_weather_attributes_handles_missing_fields():
    raw = {"elevation": 120.0, "current": {"time": "2026-11-27T12:00", "temperature_2m": 18.4}}
    parsed = extract_weather_attributes(raw)
    assert parsed["temperature_c"] == 18.4
    assert parsed["relative_humidity_pct"] is None
    assert parsed["wind_speed_kmh"] is None
    assert parsed["elevation_m"] == 120.0


def test_fetch_json_with_retry_recovers_from_429_and_timeout():
    mock_session = MagicMock()
    mock_session.get.side_effect = [
        requests.exceptions.Timeout("timed out"),
        _mock_response(429, headers={"Retry-After": "0.01"}),
        _mock_response(200, json_data={"ok": True}),
    ]
    with patch("src.ingestion.utils.time.sleep", return_value=None) as mock_sleep:
        data = fetch_json_with_retry("https://example.com/api", max_retries=3, backoff_factor=0.01, session=mock_session)
    assert data == {"ok": True}
    assert mock_session.get.call_count == 3
    assert mock_sleep.call_count == 2


def test_fetch_json_with_retry_raises_on_404_without_retry():
    mock_session = MagicMock()
    mock_session.get.return_value = _mock_response(404)
    with pytest.raises(requests.exceptions.HTTPError):
        fetch_json_with_retry("https://example.com/missing", max_retries=3, session=mock_session)
    assert mock_session.get.call_count == 1


def test_fetch_json_with_retry_raises_on_invalid_json():
    mock_session = MagicMock()
    mock_session.get.return_value = _mock_response(200, json_exc=ValueError("bad json"))
    with pytest.raises(ValueError):
        fetch_json_with_retry("https://example.com/badjson", max_retries=2, session=mock_session)


def test_weather_batch_deduplicates_nearby_coordinates():
    # Two earthquakes rounding to the same (38.82, -122.76) and one invalid coordinate
    coords = [
        (38.821, -122.761),
        (38.824, -122.764),
        (95.0, 200.0),  # out of bounds -> skipped
        (None, -120.0),  # missing -> skipped
    ]
    mock_weather_payload = {
        "elevation": 500.0,
        "current": {
            "time": "2026-11-27T12:15",
            "temperature_2m": 14.2,
            "relative_humidity_2m": 55,
            "wind_speed_10m": 8.5,
            "wind_direction_10m": 180,
            "surface_pressure": 960.0,
            "precipitation": 0.0,
            "weather_code": 1,
            "is_day": 1,
        },
    }
    mock_session = MagicMock()
    mock_session.get.return_value = _mock_response(200, json_data=mock_weather_payload)

    cache, raw_records = fetch_weather_batch(
        coordinates=coords,
        coord_precision=2,
        request_delay_sec=0.0,
        session=mock_session,
    )
    assert len(cache) == 1
    assert round_coordinates(38.821, -122.761, 2) in cache
    assert len(raw_records) == 1
    assert mock_session.get.call_count == 1


def test_run_ingestion_writes_landing_files_with_mocked_apis(tmp_path: Path):
    with SAMPLE_EQ_PATH.open("r", encoding="utf-8") as fh:
        sample_eq = json.load(fh)
    with SAMPLE_WX_PATH.open("r", encoding="utf-8") as fh:
        sample_wx = json.load(fh)
    first_wx_raw = sample_wx["records"][0]["raw_response"]

    eq_dir = tmp_path / "earthquakes"
    wx_dir = tmp_path / "weather"

    with (
        patch("src.ingestion.ingest.fetch_usgs_earthquakes", return_value=sample_eq),
        patch("src.ingestion.weather_api.fetch_weather_for_coordinates", return_value=first_wx_raw),
    ):
        summary = run_ingestion(
            earthquakes_dir=eq_dir,
            weather_dir=wx_dir,
            request_delay_sec=0.0,
        )

    assert summary["earthquake_count"] == len(sample_eq["features"])
    assert summary["enriched_earthquake_count"] == len(sample_eq["features"])
    assert Path(summary["earthquakes_raw_file"]).exists()
    assert Path(summary["weather_raw_file"]).exists()

