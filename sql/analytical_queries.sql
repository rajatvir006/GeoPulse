-- ============================================================================
-- GeoPulse Analytical SQL Queries (Star Schema + 3NF)
-- ============================================================================

-- 1. Executive Summary KPIs
SELECT
    COUNT(*)                        AS total_earthquakes,
    ROUND(AVG(magnitude), 2)        AS avg_magnitude,
    ROUND(MAX(magnitude), 2)        AS max_magnitude,
    ROUND(AVG(depth_km), 2)         AS avg_depth_km,
    SUM(tsunami_flag)               AS tsunami_alerts,
    ROUND(AVG(temperature_c), 2)    AS avg_surface_temp_c
FROM FactEarthquakeWeather;

-- 2. Earthquake Distribution by Magnitude Category
SELECT
    dm.magnitude_category,
    dm.severity_description,
    COUNT(f.earthquake_id)          AS event_count,
    ROUND(AVG(f.depth_km), 2)       AS avg_depth_km,
    ROUND(MAX(f.magnitude), 2)      AS peak_magnitude
FROM FactEarthquakeWeather f
JOIN DimMagnitude dm ON f.magnitude_sk = dm.magnitude_sk
GROUP BY dm.magnitude_category, dm.severity_description
ORDER BY event_count DESC;

-- 3. Top 10 Strongest Earthquakes with Local Weather Context
SELECT
    f.earthquake_id,
    dl.place_description,
    dl.region,
    f.magnitude,
    f.depth_km,
    f.tsunami_flag,
    f.temperature_c,
    f.relative_humidity_pct,
    f.wind_speed_kmh,
    dw.weather_condition,
    f.event_timestamp_utc
FROM FactEarthquakeWeather f
JOIN DimLocation dl ON f.location_sk = dl.location_sk
JOIN DimWeather dw  ON f.weather_sk = dw.weather_sk
ORDER BY f.magnitude DESC, f.event_timestamp_utc DESC
LIMIT 10;

-- 4. Regional Seismic Activity & Atmospheric Summary
SELECT
    COALESCE(dl.region, 'Unknown')  AS region,
    COUNT(f.earthquake_id)          AS earthquake_count,
    ROUND(AVG(f.magnitude), 2)      AS avg_magnitude,
    ROUND(MAX(f.magnitude), 2)      AS max_magnitude,
    ROUND(AVG(f.depth_km), 2)       AS avg_depth_km,
    ROUND(AVG(f.temperature_c), 2)  AS avg_temperature_c,
    ROUND(AVG(f.wind_speed_kmh), 2) AS avg_wind_speed_kmh
FROM FactEarthquakeWeather f
JOIN DimLocation dl ON f.location_sk = dl.location_sk
GROUP BY COALESCE(dl.region, 'Unknown')
ORDER BY earthquake_count DESC
LIMIT 20;

-- 5. Hourly Seismic Frequency by Time-of-Day Bucket
SELECT
    dt.hour_24,
    dt.time_of_day_bucket,
    COUNT(f.earthquake_id)     AS event_count,
    ROUND(AVG(f.magnitude), 2) AS avg_magnitude
FROM FactEarthquakeWeather f
JOIN DimTime dt ON f.time_sk = dt.time_sk
GROUP BY dt.hour_24, dt.time_of_day_bucket
ORDER BY dt.hour_24 ASC;

-- 6. Weather Condition Breakdown Across Earthquake Locations
SELECT
    dw.weather_condition,
    dw.temperature_band,
    dw.wind_category,
    COUNT(f.earthquake_id)             AS event_count,
    ROUND(AVG(f.temperature_c), 2)     AS avg_temp_c,
    ROUND(AVG(f.relative_humidity_pct), 2) AS avg_humidity_pct
FROM FactEarthquakeWeather f
JOIN DimWeather dw ON f.weather_sk = dw.weather_sk
GROUP BY dw.weather_condition, dw.temperature_band, dw.wind_category
ORDER BY event_count DESC;

