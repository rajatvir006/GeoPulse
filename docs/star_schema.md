# Analytical Star Schema (Gold Layer)

## Fact Table Grain

- **`FactEarthquakeWeather` Grain**: **One row per unique USGS earthquake event (`earthquake_id`)**, enriched with the latest concurrent Open-Meteo surface weather snapshot at the event's rounded coordinate grid (`0.01°` precision, ~1.1 km).

## Star Schema Diagram

```mermaid
erDiagram
    DimLocation ||--o{ FactEarthquakeWeather : "location_sk"
    DimDate ||--o{ FactEarthquakeWeather : "date_sk"
    DimTime ||--o{ FactEarthquakeWeather : "time_sk"
    DimMagnitude ||--o{ FactEarthquakeWeather : "magnitude_sk"
    DimWeather ||--o{ FactEarthquakeWeather : "weather_sk"

    FactEarthquakeWeather {
        INTEGER earthquake_fact_sk PK
        TEXT earthquake_id UK
        INTEGER location_sk FK
        INTEGER date_sk FK
        INTEGER time_sk FK
        INTEGER magnitude_sk FK
        INTEGER weather_sk FK
        REAL magnitude
        REAL depth_km
        INTEGER significance
        INTEGER tsunami_flag
        REAL temperature_c
        REAL relative_humidity_pct
        REAL wind_speed_kmh
        REAL wind_direction_deg
        REAL surface_pressure_hpa
        REAL precipitation_mm
        INTEGER is_day
        TEXT alert_level
        TEXT status
        TEXT event_url
        TEXT event_timestamp_utc
        TEXT updated_at_utc
        TEXT ingested_at_utc
    }

    DimLocation {
        INTEGER location_sk PK
        INTEGER location_id UK
        REAL latitude
        REAL longitude
        REAL rounded_latitude
        REAL rounded_longitude
        TEXT place_description
        TEXT region
    }

    DimDate {
        INTEGER date_sk PK
        TEXT full_date UK
        INTEGER year
        INTEGER quarter
        INTEGER month
        TEXT month_name
        INTEGER day_of_month
        INTEGER day_of_week
        TEXT day_name
        INTEGER is_weekend
    }

    DimTime {
        INTEGER time_sk PK
        TEXT time_utc UK
        INTEGER hour_24
        INTEGER minute
        TEXT time_of_day_bucket
    }

    DimMagnitude {
        INTEGER magnitude_sk PK
        TEXT magnitude_category UK
        REAL min_magnitude
        REAL max_magnitude
        TEXT severity_description
    }

    DimWeather {
        INTEGER weather_sk PK
        INTEGER weather_code
        TEXT weather_condition
        TEXT temperature_band
        TEXT wind_category
        TEXT humidity_band
    }
```

## Measures & Dimension Attributes

### Fact Measures (`FactEarthquakeWeather`)
- Seismic measures: `magnitude`, `depth_km`, `significance`, `tsunami_flag`
- Atmospheric context measures: `temperature_c`, `relative_humidity_pct`, `wind_speed_kmh`, `wind_direction_deg`, `surface_pressure_hpa`, `precipitation_mm`, `is_day`
- Degenerate / lineage fields: `earthquake_id`, `alert_level`, `status`, `event_url`, `event_timestamp_utc`, `updated_at_utc`, `ingested_at_utc`

### Dimensions
- **`DimLocation`**: Exact epicenter coordinates, rounded weather-grid coordinates, USGS place description, and derived region.
- **`DimDate`**: `YYYYMMDD` integer surrogate key with calendar hierarchy (`year`, `quarter`, `month`, `day_name`, `is_weekend`).
- **`DimTime`**: `HHMM` integer surrogate key with `hour_24`, `minute`, and `time_of_day_bucket` (`Night`, `Morning`, `Afternoon`, `Evening`).
- **`DimMagnitude`**: Standardized severity bands (`Micro`, `Minor`, `Light`, `Moderate`, `Strong`, `Major`, `Great`, `Unknown`).
- **`DimWeather`**: Categorical weather profile (`weather_code`, `weather_condition`, `temperature_band`, `wind_category`, `humidity_band`).

