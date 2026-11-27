-- ============================================================================
-- GeoPulse Master Database DDL Script
-- Creates both the 3NF Operational Schema and the Gold Star Schema.
-- ============================================================================

PRAGMA foreign_keys = ON;

-- ----------------------------------------------------------------------------
-- PART 1: 3NF NORMALIZED OPERATIONAL TABLES
-- ----------------------------------------------------------------------------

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

CREATE INDEX IF NOT EXISTS idx_earthquakes_location ON earthquakes (location_id);
CREATE INDEX IF NOT EXISTS idx_earthquakes_time ON earthquakes (time_id);
CREATE INDEX IF NOT EXISTS idx_earthquakes_magnitude ON earthquakes (magnitude);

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

CREATE INDEX IF NOT EXISTS idx_weather_location_time ON weather_observations (location_id, time_id);

-- ----------------------------------------------------------------------------
-- PART 2: GOLD ANALYTICAL STAR SCHEMA TABLES
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS DimLocation (
    location_sk        INTEGER PRIMARY KEY AUTOINCREMENT,
    location_id        INTEGER NOT NULL UNIQUE,
    latitude           REAL NOT NULL,
    longitude          REAL NOT NULL,
    rounded_latitude   REAL NOT NULL,
    rounded_longitude  REAL NOT NULL,
    place_description  TEXT,
    region             TEXT
);

CREATE TABLE IF NOT EXISTS DimDate (
    date_sk       INTEGER PRIMARY KEY,
    full_date     TEXT NOT NULL UNIQUE,
    year          INTEGER NOT NULL,
    quarter       INTEGER NOT NULL,
    month         INTEGER NOT NULL,
    month_name    TEXT NOT NULL,
    day_of_month  INTEGER NOT NULL,
    day_of_week   INTEGER NOT NULL,
    day_name      TEXT NOT NULL,
    is_weekend    INTEGER NOT NULL CHECK (is_weekend IN (0, 1))
);

CREATE TABLE IF NOT EXISTS DimTime (
    time_sk             INTEGER PRIMARY KEY,
    time_utc            TEXT NOT NULL UNIQUE,
    hour_24             INTEGER NOT NULL CHECK (hour_24 BETWEEN 0 AND 23),
    minute              INTEGER NOT NULL CHECK (minute BETWEEN 0 AND 59),
    time_of_day_bucket  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS DimMagnitude (
    magnitude_sk          INTEGER PRIMARY KEY AUTOINCREMENT,
    magnitude_category    TEXT NOT NULL UNIQUE,
    min_magnitude         REAL,
    max_magnitude         REAL,
    severity_description  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS DimWeather (
    weather_sk         INTEGER PRIMARY KEY AUTOINCREMENT,
    weather_code       INTEGER,
    weather_condition  TEXT NOT NULL,
    temperature_band   TEXT NOT NULL,
    wind_category      TEXT NOT NULL,
    humidity_band      TEXT NOT NULL,
    UNIQUE (weather_code, temperature_band, wind_category, humidity_band)
);

CREATE TABLE IF NOT EXISTS FactEarthquakeWeather (
    earthquake_fact_sk     INTEGER PRIMARY KEY AUTOINCREMENT,
    earthquake_id          TEXT NOT NULL UNIQUE,
    location_sk            INTEGER NOT NULL,
    date_sk                INTEGER NOT NULL,
    time_sk                INTEGER NOT NULL,
    magnitude_sk           INTEGER NOT NULL,
    weather_sk             INTEGER NOT NULL,
    magnitude              REAL,
    depth_km               REAL,
    significance           INTEGER,
    tsunami_flag           INTEGER NOT NULL DEFAULT 0,
    temperature_c          REAL,
    relative_humidity_pct  REAL,
    wind_speed_kmh         REAL,
    wind_direction_deg     REAL,
    surface_pressure_hpa   REAL,
    precipitation_mm       REAL,
    is_day                 INTEGER,
    alert_level            TEXT,
    status                 TEXT,
    event_url              TEXT,
    event_timestamp_utc    TEXT NOT NULL,
    updated_at_utc         TEXT,
    ingested_at_utc        TEXT NOT NULL,
    FOREIGN KEY (location_sk)  REFERENCES DimLocation (location_sk),
    FOREIGN KEY (date_sk)      REFERENCES DimDate (date_sk),
    FOREIGN KEY (time_sk)      REFERENCES DimTime (time_sk),
    FOREIGN KEY (magnitude_sk) REFERENCES DimMagnitude (magnitude_sk),
    FOREIGN KEY (weather_sk)   REFERENCES DimWeather (weather_sk)
);

CREATE INDEX IF NOT EXISTS idx_fact_date ON FactEarthquakeWeather (date_sk);
CREATE INDEX IF NOT EXISTS idx_fact_location ON FactEarthquakeWeather (location_sk);
CREATE INDEX IF NOT EXISTS idx_fact_magnitude ON FactEarthquakeWeather (magnitude_sk);
CREATE INDEX IF NOT EXISTS idx_fact_weather ON FactEarthquakeWeather (weather_sk);
