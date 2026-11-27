-- ============================================================================
-- GeoPulse 3NF Normalized Relational Schema (OLTP / Operational Store)
-- Compatible with SQLite and standard ANSI SQL databases.
-- ============================================================================

PRAGMA foreign_keys = ON;

-- 1. Location Entity (eliminates transitive location attributes from Earthquake/Weather)
CREATE TABLE IF NOT EXISTS locations (
    location_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    latitude           REAL NOT NULL CHECK (latitude >= -90.0 AND latitude <= 90.0),
    longitude          REAL NOT NULL CHECK (longitude >= -180.0 AND longitude <= 180.0),
    rounded_latitude   REAL NOT NULL CHECK (rounded_latitude >= -90.0 AND rounded_latitude <= 90.0),
    rounded_longitude  REAL NOT NULL CHECK (rounded_longitude >= -180.0 AND rounded_longitude <= 180.0),
    place_description  TEXT,
    region             TEXT,
    created_at_utc     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    UNIQUE (latitude, longitude)
);

CREATE INDEX IF NOT EXISTS idx_locations_rounded_coords
    ON locations (rounded_latitude, rounded_longitude);

-- 2. Time Entity (normalized temporal attributes derived solely from UTC timestamp)
CREATE TABLE IF NOT EXISTS time_records (
    time_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp_utc  TEXT NOT NULL UNIQUE,
    date_utc       TEXT NOT NULL,
    year           INTEGER NOT NULL,
    month          INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),
    day            INTEGER NOT NULL CHECK (day BETWEEN 1 AND 31),
    hour           INTEGER NOT NULL CHECK (hour BETWEEN 0 AND 23),
    minute         INTEGER NOT NULL CHECK (minute BETWEEN 0 AND 59),
    day_of_week    TEXT NOT NULL,
    is_weekend     INTEGER NOT NULL CHECK (is_weekend IN (0, 1))
);

CREATE INDEX IF NOT EXISTS idx_time_records_date
    ON time_records (date_utc);

-- 3. Earthquake Entity (core seismic event facts keyed by USGS earthquake_id)
CREATE TABLE IF NOT EXISTS earthquakes (
    earthquake_id   TEXT PRIMARY KEY,
    location_id     INTEGER NOT NULL,
    time_id         INTEGER NOT NULL,
    magnitude       REAL CHECK (magnitude IS NULL OR (magnitude >= -2.0 AND magnitude <= 10.5)),
    mag_type        TEXT,
    depth_km        REAL CHECK (depth_km IS NULL OR (depth_km >= -10.0 AND depth_km <= 1000.0)),
    tsunami_flag    INTEGER NOT NULL DEFAULT 0 CHECK (tsunami_flag IN (0, 1)),
    alert_level     TEXT,
    significance    INTEGER,
    status          TEXT,
    event_url       TEXT,
    updated_at_utc  TEXT,
    ingested_at_utc TEXT NOT NULL,
    FOREIGN KEY (location_id) REFERENCES locations (location_id),
    FOREIGN KEY (time_id)     REFERENCES time_records (time_id)
);

CREATE INDEX IF NOT EXISTS idx_earthquakes_location
    ON earthquakes (location_id);

CREATE INDEX IF NOT EXISTS idx_earthquakes_time
    ON earthquakes (time_id);

CREATE INDEX IF NOT EXISTS idx_earthquakes_magnitude
    ON earthquakes (magnitude);

-- 4. Weather Entity (atmospheric observations keyed by location grid & observation time)
CREATE TABLE IF NOT EXISTS weather_observations (
    weather_id             INTEGER PRIMARY KEY AUTOINCREMENT,
    location_id            INTEGER NOT NULL,
    time_id                INTEGER NOT NULL,
    temperature_c          REAL CHECK (temperature_c IS NULL OR (temperature_c >= -95.0 AND temperature_c <= 65.0)),
    relative_humidity_pct  REAL CHECK (relative_humidity_pct IS NULL OR (relative_humidity_pct >= 0.0 AND relative_humidity_pct <= 100.0)),
    wind_speed_kmh         REAL CHECK (wind_speed_kmh IS NULL OR (wind_speed_kmh >= 0.0 AND wind_speed_kmh <= 500.0)),
    wind_direction_deg     REAL CHECK (wind_direction_deg IS NULL OR (wind_direction_deg >= 0.0 AND wind_direction_deg <= 360.0)),
    surface_pressure_hpa   REAL CHECK (surface_pressure_hpa IS NULL OR (surface_pressure_hpa >= 300.0 AND surface_pressure_hpa <= 1100.0)),
    precipitation_mm       REAL CHECK (precipitation_mm IS NULL OR precipitation_mm >= 0.0),
    weather_code           INTEGER,
    is_day                 INTEGER CHECK (is_day IS NULL OR is_day IN (0, 1)),
    fetched_at_utc         TEXT NOT NULL,
    FOREIGN KEY (location_id) REFERENCES locations (location_id),
    FOREIGN KEY (time_id)     REFERENCES time_records (time_id),
    UNIQUE (location_id, time_id)
);

CREATE INDEX IF NOT EXISTS idx_weather_location_time
    ON weather_observations (location_id, time_id);
