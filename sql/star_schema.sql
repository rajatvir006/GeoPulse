-- ============================================================================
-- GeoPulse Analytical Star Schema (Gold Layer / Dimensional Model)
-- Grain of FactEarthquakeWeather: One row per unique USGS earthquake event,
-- enriched with concurrent Open-Meteo surface weather at the rounded grid cell.
-- ============================================================================

PRAGMA foreign_keys = ON;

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
    date_sk       INTEGER PRIMARY KEY, -- YYYYMMDD surrogate key
    full_date     TEXT NOT NULL UNIQUE,
    year          INTEGER NOT NULL,
    quarter       INTEGER NOT NULL,
    month         INTEGER NOT NULL,
    month_name    TEXT NOT NULL,
    day_of_month  INTEGER NOT NULL,
    day_of_week   INTEGER NOT NULL,    -- 0=Monday .. 6=Sunday
    day_name      TEXT NOT NULL,
    is_weekend    INTEGER NOT NULL CHECK (is_weekend IN (0, 1))
);

CREATE TABLE IF NOT EXISTS DimTime (
    time_sk             INTEGER PRIMARY KEY, -- HHMM surrogate key (0..2359)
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
    -- Quantitative Measures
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
    -- Degenerate / Lineage Attributes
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

CREATE INDEX IF NOT EXISTS idx_fact_date
    ON FactEarthquakeWeather (date_sk);

CREATE INDEX IF NOT EXISTS idx_fact_location
    ON FactEarthquakeWeather (location_sk);

CREATE INDEX IF NOT EXISTS idx_fact_magnitude
    ON FactEarthquakeWeather (magnitude_sk);

CREATE INDEX IF NOT EXISTS idx_fact_weather
    ON FactEarthquakeWeather (weather_sk);

