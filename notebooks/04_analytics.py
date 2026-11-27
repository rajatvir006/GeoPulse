# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Gold Layer Analytics & Exploratory Intelligence (GeoPulse)
# MAGIC
# MAGIC Queries the Gold Star Schema Delta tables to produce seismic KPIs,
# MAGIC magnitude-depth distributions, regional hotspots, and concurrent surface weather metrics.
# MAGIC Note: Atmospheric enrichment is strictly contextual; weather does not cause earthquakes.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "geopulse")
dbutils.widgets.text("gold_schema", "gold")

catalog_name = dbutils.widgets.get("catalog_name")
gold_schema = dbutils.widgets.get("gold_schema")
spark.sql(f"USE CATALOG {catalog_name}")
spark.sql(f"USE SCHEMA {gold_schema}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1. Global Seismic & Weather KPIs
# MAGIC SELECT
# MAGIC     COUNT(*)                     AS total_earthquakes,
# MAGIC     ROUND(AVG(magnitude), 2)     AS avg_magnitude,
# MAGIC     ROUND(MAX(magnitude), 2)     AS max_magnitude,
# MAGIC     ROUND(AVG(depth_km), 2)      AS avg_depth_km,
# MAGIC     SUM(tsunami_flag)            AS tsunami_alerts,
# MAGIC     ROUND(AVG(temperature_c), 2) AS avg_surface_temp_c
# MAGIC FROM FactEarthquakeWeather;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 2. Magnitude Severity Breakdown
# MAGIC SELECT
# MAGIC     dm.magnitude_category,
# MAGIC     dm.severity_description,
# MAGIC     COUNT(f.earthquake_id)    AS event_count,
# MAGIC     ROUND(AVG(f.depth_km), 2) AS avg_depth_km,
# MAGIC     ROUND(MAX(f.magnitude), 2) AS max_magnitude
# MAGIC FROM FactEarthquakeWeather f
# MAGIC JOIN DimMagnitude dm ON f.magnitude_sk = dm.magnitude_sk
# MAGIC GROUP BY dm.magnitude_category, dm.severity_description
# MAGIC ORDER BY event_count DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 3. Top 15 Regions by Seismic Activity
# MAGIC SELECT *
# MAGIC FROM GoldRegionalSummary
# MAGIC ORDER BY earthquake_count DESC
# MAGIC LIMIT 15;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 4. Concurrent Weather Conditions During Seismic Events
# MAGIC SELECT
# MAGIC     dw.temperature_band,
# MAGIC     dw.wind_category,
# MAGIC     dw.humidity_band,
# MAGIC     COUNT(f.earthquake_id)                AS event_count,
# MAGIC     ROUND(AVG(f.temperature_c), 2)        AS avg_temp_c,
# MAGIC     ROUND(AVG(f.wind_speed_kmh), 2)       AS avg_wind_kmh,
# MAGIC     ROUND(AVG(f.relative_humidity_pct), 2) AS avg_humidity_pct
# MAGIC FROM FactEarthquakeWeather f
# MAGIC JOIN DimWeather dw ON f.weather_sk = dw.weather_sk
# MAGIC GROUP BY dw.temperature_band, dw.wind_category, dw.humidity_band
# MAGIC ORDER BY event_count DESC;

