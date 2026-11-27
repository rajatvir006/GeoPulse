"""Shared utility functions for GeoPulse API ingestion and file handling."""

from __future__ import annotations

import json
import logging
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import requests

# Resolve project root reliably regardless of working directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]
LANDING_EARTHQUAKES_DIR = PROJECT_ROOT / "landing_zone" / "earthquakes"
LANDING_WEATHER_DIR = PROJECT_ROOT / "landing_zone" / "weather"
DATA_DIR = PROJECT_ROOT / "data"
LOGS_DIR = PROJECT_ROOT / "logs"

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def get_logger(name: str, log_file: str = "geopulse_pipeline.log") -> logging.Logger:
    """Configure and return a logger that writes to both console and logs/."""
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)
    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

    file_handler = logging.FileHandler(LOGS_DIR / log_file, encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    logger.propagate = False
    return logger


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_file_timestamp() -> str:
    """Return a filesystem-safe UTC timestamp string for raw landing zone files."""
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def epoch_ms_to_iso_utc(epoch_ms: Optional[int | float]) -> Optional[str]:
    """Convert Unix epoch milliseconds to ISO-8601 UTC string, or None if invalid."""
    if epoch_ms is None:
        return None
    try:
        seconds = float(epoch_ms) / 1000.0
        return datetime.fromtimestamp(seconds, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (TypeError, ValueError, OSError):
        return None


def safe_float(value: Any) -> Optional[float]:
    """Safely convert a value to float, returning None on missing or invalid input."""
    if value is None or value == "":
        return None
    try:
        result = float(value)
        return result
    except (TypeError, ValueError):
        return None


def safe_int(value: Any) -> Optional[int]:
    """Safely convert a value to int, returning None on missing or invalid input."""
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def round_coordinates(
    latitude: float,
    longitude: float,
    precision: int = 2,
) -> Tuple[float, float]:
    """Round coordinates to reduce redundant weather API calls for nearby events."""
    return round(float(latitude), precision), round(float(longitude), precision)


def _compute_backoff_delay(
    attempt: int,
    base_delay: float,
    retry_after_header: Optional[str] = None,
) -> float:
    """Compute wait duration using Retry-After header or exponential backoff with jitter."""
    if retry_after_header:
        try:
            retry_after = float(retry_after_header)
            if retry_after > 0:
                return min(retry_after, 60.0)
        except ValueError:
            pass
    exponential = base_delay * (2 ** attempt)
    jitter = random.uniform(0.0, 0.5)
    return min(exponential + jitter, 60.0)


def fetch_json_with_retry(
    url: str,
    params: Optional[Dict[str, Any]] = None,
    timeout: int = 15,
    max_retries: int = 3,
    backoff_factor: float = 1.0,
    session: Optional[requests.Session] = None,
    logger: Optional[logging.Logger] = None,
) -> Dict[str, Any]:
    """Perform an HTTP GET request with status validation, retries, and rate-limit handling.

    Raises:
        requests.RequestException: When all retry attempts fail or a non-retryable HTTP error occurs.
        ValueError: When the response body cannot be parsed as JSON.
    """
    log = logger or get_logger(__name__)
    http = session or requests
    headers = {"User-Agent": "GeoPulse-DataPipeline/1.0"}

    last_exception: Optional[Exception] = None

    for attempt in range(max_retries + 1):
        try:
            response = http.get(url, params=params, headers=headers, timeout=timeout)

            if response.status_code in RETRYABLE_STATUS_CODES:
                retry_after = response.headers.get("Retry-After")
                if attempt < max_retries:
                    delay = _compute_backoff_delay(attempt, backoff_factor, retry_after)
                    log.warning(
                        "HTTP %s from %s (attempt %d/%d). Retrying in %.2fs.",
                        response.status_code,
                        url,
                        attempt + 1,
                        max_retries + 1,
                        delay,
                    )
                    time.sleep(delay)
                    continue
                response.raise_for_status()

            response.raise_for_status()
            return response.json()

        except requests.exceptions.Timeout as exc:
            last_exception = exc
            if attempt < max_retries:
                delay = _compute_backoff_delay(attempt, backoff_factor)
                log.warning(
                    "Request timeout for %s (attempt %d/%d). Retrying in %.2fs.",
                    url,
                    attempt + 1,
                    max_retries + 1,
                    delay,
                )
                time.sleep(delay)
                continue
            log.error("Request timed out after %d attempts: %s", max_retries + 1, url)
            raise

        except requests.exceptions.ConnectionError as exc:
            last_exception = exc
            if attempt < max_retries:
                delay = _compute_backoff_delay(attempt, backoff_factor)
                log.warning(
                    "Connection error for %s (attempt %d/%d): %s. Retrying in %.2fs.",
                    url,
                    attempt + 1,
                    max_retries + 1,
                    exc,
                    delay,
                )
                time.sleep(delay)
                continue
            log.error("Connection failed after %d attempts: %s", max_retries + 1, url)
            raise

        except requests.exceptions.HTTPError as exc:
            log.error("Non-retryable HTTP error for %s: %s", url, exc)
            raise

        except ValueError as exc:
            log.error("Invalid JSON received from %s: %s", url, exc)
            raise

    if last_exception is not None:
        raise last_exception
    raise RuntimeError(f"Unexpected retry loop termination for {url}")


def save_raw_json(payload: Any, directory: Path, prefix: str, timestamp: Optional[str] = None) -> Path:
    """Persist raw JSON payload to a timestamped file in the landing zone."""
    directory.mkdir(parents=True, exist_ok=True)
    ts = timestamp or utc_file_timestamp()
    output_path = directory / f"{prefix}_{ts}.json"
    with output_path.open("w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, ensure_ascii=False)
    return output_path

