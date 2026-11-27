# Data Dictionary

## 1. Silver Layer (`silver_earthquake_weather`)

| Column | Data Type | Nullable | Description | Source |
| :--- | :--- | :--- | :--- | :--- |
| `earthquake_id` | STRING | No | Unique USGS seismic event identifier | `feature.id` |
| `magnitude` | DOUBLE | Yes | Seismic magnitude (`-2.0` to `10.5`) | `properties.mag` |
| `mag_type` | STRING | Yes | Magnitude calculation scale (e.g., `ml`, `md`, `mb`, `mw`) | `properties.magType` |
| `place` | STRING | Yes | Human-readable distance and reference location | `properties.place` |
| `region` | STRING | No | Extracted state, country, or oceanic region | Derived from `place` |
| `event_time_ms` | LONG | Yes | Event occurrence time in Unix epoch milliseconds | `properties.time` |
| `event_timestamp_utc` | TIMESTAMP / STRING | No | Event UTC timestamp (`YYYY-MM-DDTHH:MM:SSZ`) | Derived |
| `updated_time_ms` | LONG | Yes | Last USGS revision time in epoch milliseconds | `properties.updated` |
| `updated_timestamp_utc` | TIMESTAMP / STRING | Yes | Last USGS revision UTC timestamp | Derived |
| `longitude` | DOUBLE | No | Epicenter longitude (`-180.0` to `180.0`) | `geometry.coordinates[0]` |
| `latitude` | DOUBLE | No | Epicenter latitude (`-90.0` to `90.0`) | `geometry.coordinates[1]` |
| `depth_km` | DOUBLE | Yes | Hypocenter depth in kilometers (`-10.0` to `1000.0`) | `geometry.coordinates[2]` |
| `rounded_latitude` | DOUBLE | No | Latitude rounded to 2 decimals for weather grid join | Derived |
| `rounded_longitude` | DOUBLE | No | Longitude rounded to 2 decimals for weather grid join | Derived |
| `coord_key` | STRING | No | Composite rounded coordinate key (`lat,lon`) | Derived |
| `tsunami_flag` | INT | No | Tsunami alert indicator (`1` = alert issued, `0` = none) | `properties.tsunami` |
| `alert` | STRING | Yes | USGS PAGER alert level (`green`, `yellow`, `orange`, `red`) | `properties.alert` |
| `significance` | INT | Yes | USGS event significance score (`0` to `1000+`) | `properties.sig` |
| `status` | STRING | Yes | Review status (`automatic`, `reviewed`, `deleted`) | `properties.status` |
| `event_url` | STRING | Yes | Link to USGS event detail page | `properties.url` |
| `temperature_c` | DOUBLE | Yes | 2m air temperature at epicenter grid (°C, `-95` to `65`) | Open-Meteo `current.temperature_2m` |
| `relative_humidity_pct` | DOUBLE | Yes | 2m relative humidity (`0` to `100` %) | Open-Meteo `current.relative_humidity_2m` |
| `wind_speed_kmh` | DOUBLE | Yes | 10m wind speed (`0` to `500` km/h) | Open-Meteo `current.wind_speed_10m` |
| `wind_direction_deg` | DOUBLE | Yes | 10m wind direction (`0` to `360` degrees) | Open-Meteo `current.wind_direction_10m` |
| `surface_pressure_hpa` | DOUBLE | Yes | Surface atmospheric pressure (`300` to `1100` hPa) | Open-Meteo `current.surface_pressure` |
| `precipitation_mm` | DOUBLE | Yes | Current precipitation (`>= 0` mm) | Open-Meteo `current.precipitation` |
| `weather_code` | INT | Yes | WMO weather interpretation code | Open-Meteo `current.weather_code` |
| `is_day` | INT | Yes | Daylight indicator (`1` = day, `0` = night) | Open-Meteo `current.is_day` |
| `elevation_m` | DOUBLE | Yes | Grid terrain elevation in meters | Open-Meteo `elevation` |
| `ingested_at_utc` | TIMESTAMP / STRING | No | Bronze ingestion timestamp (UTC) | Pipeline |
| `silver_processed_at_utc` | TIMESTAMP / STRING | No | Silver transformation timestamp (UTC) | Pipeline |

## 2. Gold Star Schema Summary

- **`FactEarthquakeWeather`**: `earthquake_fact_sk` (PK), `earthquake_id` (UK), `location_sk` (FK), `date_sk` (FK), `time_sk` (FK), `magnitude_sk` (FK), `weather_sk` (FK), plus seismic and atmospheric measures.
- **`DimLocation`**: `location_sk` (PK), `location_id`, `latitude`, `longitude`, `rounded_latitude`, `rounded_longitude`, `place_description`, `region`.
- **`DimDate`**: `date_sk` (PK, `YYYYMMDD`), `full_date`, `year`, `quarter`, `month`, `month_name`, `day_of_month`, `day_of_week`, `day_name`, `is_weekend`.
- **`DimTime`**: `time_sk` (PK, `HHMM`), `time_utc`, `hour_24`, `minute`, `time_of_day_bucket`.
- **`DimMagnitude`**: `magnitude_sk` (PK), `magnitude_category`, `min_magnitude`, `max_magnitude`, `severity_description`.
- **`DimWeather`**: `weather_sk` (PK), `weather_code`, `weather_condition`, `temperature_band`, `wind_category`, `humidity_band`.

