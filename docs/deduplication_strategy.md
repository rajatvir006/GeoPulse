# Deduplication & Incremental Merge Strategy

## 1. Earthquake Event IDs (`earthquake_id`)

Every seismic event from the USGS GeoJSON feed includes a globally unique `id` (e.g., `us6000udq5`, `nc75470021`). This identifier serves as the natural business key across all layers:
- **3NF Database (`earthquakes`)**: `earthquake_id TEXT PRIMARY KEY`
- **Silver Delta Table (`silver_earthquake_weather`)**: Deduplicated on `earthquake_id`
- **Gold Fact Table (`FactEarthquakeWeather`)**: `earthquake_id` unique constraint / Delta `MERGE` key

## 2. Handling Updated Earthquake Records

USGS frequently revises earthquake attributes (`magnitude`, `depth_km`, `status` from `automatic` to `reviewed`, `alert`, `tsunami`) in subsequent feed snapshots and updates the `properties.updated` epoch timestamp (`updated_at_utc`).

- **Within-Batch Deduplication (Silver)**: When multiple raw landing files contain the same `earthquake_id`, a PySpark `Window.partitionBy("earthquake_id").orderBy(desc("updated_time_ms"), desc("ingested_at_utc"))` (or Pandas `sort_values` + `drop_duplicates(keep="first")`) keeps only the newest revision.
- **Cross-Batch Incremental Updates**:
  - **SQLite 3NF**: Uses `INSERT ... ON CONFLICT(earthquake_id) DO UPDATE SET ... WHERE excluded.updated_at_utc IS NULL OR earthquakes.updated_at_utc IS NULL OR excluded.updated_at_utc >= earthquakes.updated_at_utc`. Stale revisions older than the stored `updated_at_utc` are skipped (`skipped_stale`).
  - **Databricks Delta Lake**: Uses `DeltaTable.merge()` matching on `tgt.earthquake_id = src.earthquake_id` with `whenMatchedUpdateAll(condition="src.updated_time_ms IS NULL OR tgt.updated_time_ms IS NULL OR src.updated_time_ms >= tgt.updated_time_ms")` and `whenNotMatchedInsertAll()`.

## 3. Repeated Pipeline Execution (Idempotency)

Running ingestion, 3NF loading, or Medallion processing multiple times on the same landing zone files is strictly **idempotent**:
- `locations` upserts on `UNIQUE(latitude, longitude)` and returns the existing `location_id`.
- `time_records` inserts with `ON CONFLICT(timestamp_utc) DO NOTHING` and returns the existing `time_id`.
- `earthquakes` updates only when `updated_at_utc >= existing` and never inserts duplicate rows.
- `FactEarthquakeWeather` and all Gold dimensions use `ON CONFLICT` (SQLite) or `DeltaTable.merge()` (Databricks) keyed on natural/surrogate keys, preserving constant row counts across repeated runs.

## 4. Weather Record Association & API Call Deduplication

- **Ingestion-Time Caching**: Before calling Open-Meteo, coordinates are rounded to 2 decimal places (~1.1 km grid via `round_coordinates(lat, lon, precision=2)`). In our live ingestion test of 196 earthquakes, coordinate rounding reduced Open-Meteo API calls to 183 unique pairs while maintaining 100% enrichment coverage.
- **3NF Weather Deduplication**: `weather_observations` enforces `UNIQUE(location_id, time_id)` using the rounded grid coordinate's `location_id`, preventing duplicate weather rows when multiple aftershocks occur in the same grid cell.
- **Silver Join Association**: Earthquakes are left-joined to the latest deduplicated weather observation matching `coord_key` (`rounded_latitude,rounded_longitude`), ensuring zero row multiplication (`1:1` earthquake-to-weather enrichment) and preserving seismic events even if an external weather call fails.

