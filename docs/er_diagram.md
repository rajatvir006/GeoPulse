# Entity-Relationship (ER) Diagram — 3NF Normalized Schema

## Normalization Design Rationale

The operational schema in [normalized_schema.sql](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/sql/normalized_schema.sql) adheres to **Third Normal Form (3NF)**:

1. **1NF**: Every column holds atomic scalar values (nested GeoJSON `properties` and `geometry.coordinates` arrays are flattened into discrete columns; no repeating groups).
2. **2NF**: Every non-key column depends on the entire primary key (`earthquake_id` for `earthquakes`, `location_id` for `locations`, `time_id` for `time_records`, `weather_id` for `weather_observations`).
3. **3NF**: Transitive dependencies are removed:
   - `place_description`, `region`, `rounded_latitude`, and `rounded_longitude` depend on geographical coordinates (`locations`), not on `earthquake_id`.
   - Calendar and clock attributes (`date_utc`, `year`, `month`, `day`, `hour`, `minute`, `day_of_week`, `is_weekend`) depend on `timestamp_utc` (`time_records`), not on individual seismic or weather events.
   - Weather readings reference their rounded grid coordinate row in `locations` and observation time in `time_records`, avoiding duplication across nearby seismic aftershocks.

## ER Diagram

```mermaid
erDiagram
    locations ||--o{ earthquakes : "hosts_epicenter"
    locations ||--o{ weather_observations : "observed_at_grid"
    time_records ||--o{ earthquakes : "occurred_at"
    time_records ||--o{ weather_observations : "measured_at"

    locations {
        INTEGER location_id PK
        REAL latitude "UNIQUE(latitude, longitude)"
        REAL longitude "UNIQUE(latitude, longitude)"
        REAL rounded_latitude
        REAL rounded_longitude
        TEXT place_description
        TEXT region
        TEXT created_at_utc
    }

    time_records {
        INTEGER time_id PK
        TEXT timestamp_utc UK
        TEXT date_utc
        INTEGER year
        INTEGER month
        INTEGER day
        INTEGER hour
        INTEGER minute
        TEXT day_of_week
        INTEGER is_weekend
    }

    earthquakes {
        TEXT earthquake_id PK
        INTEGER location_id FK
        INTEGER time_id FK
        REAL magnitude
        TEXT mag_type
        REAL depth_km
        INTEGER tsunami_flag
        TEXT alert_level
        INTEGER significance
        TEXT status
        TEXT event_url
        TEXT updated_at_utc
        TEXT ingested_at_utc
    }

    weather_observations {
        INTEGER weather_id PK
        INTEGER location_id FK "UNIQUE(location_id, time_id)"
        INTEGER time_id FK "UNIQUE(location_id, time_id)"
        REAL temperature_c
        REAL relative_humidity_pct
        REAL wind_speed_kmh
        REAL wind_direction_deg
        REAL surface_pressure_hpa
        REAL precipitation_mm
        INTEGER weather_code
        INTEGER is_day
        TEXT fetched_at_utc
    }
```

