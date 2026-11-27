# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze Layer Ingestion (GeoPulse)
# MAGIC
# MAGIC Ingests raw USGS Earthquake GeoJSON and Open-Meteo JSON files from landing storage
# MAGIC into Unity Catalog Delta Lake Bronze tables (`bronze_earthquakes`, `bronze_weather`),
# MAGIC preserving full original payloads and adding ingestion timestamps.

# COMMAND ----------

# Configure notebook widgets for parameterized Databricks execution
dbutils.widgets.text("catalog_name", "geopulse")
dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("landing_base_path", "/Volumes/geopulse/landing/raw")
dbutils.widgets.text("repo_root", "/Workspace/Repos/geopulse-earthquake-weather-pipeline")

catalog_name = dbutils.widgets.get("catalog_name")
bronze_schema = dbutils.widgets.get("bronze_schema")
landing_base_path = dbutils.widgets.get("landing_base_path")
repo_root = dbutils.widgets.get("repo_root")

# COMMAND ----------

import sys
if repo_root not in sys.path:
    sys.path.append(repo_root)

from src.processing.bronze import (
    ingest_bronze_earthquakes_spark,
    ingest_bronze_weather_spark,
)

# COMMAND ----------

# Ensure Unity Catalog catalog & schemas exist
spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog_name}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.{bronze_schema}")

# COMMAND ----------

earthquakes_landing = f"{landing_base_path}/earthquakes/*.json"
weather_landing = f"{landing_base_path}/weather/*.json"

bronze_eq_table = f"{catalog_name}.{bronze_schema}.bronze_earthquakes"
bronze_wx_table = f"{catalog_name}.{bronze_schema}.bronze_weather"

# COMMAND ----------

bronze_eq_df = ingest_bronze_earthquakes_spark(
    spark=spark,
    landing_path=earthquakes_landing,
    target_table=bronze_eq_table,
)

bronze_wx_df = ingest_bronze_weather_spark(
    spark=spark,
    landing_path=weather_landing,
    target_table=bronze_wx_table,
)

print(f"Bronze earthquakes rows in batch: {bronze_eq_df.count()}")
print(f"Bronze weather rows in batch: {bronze_wx_df.count()}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify Bronze Delta table row counts and latest ingestion timestamps
# MAGIC SELECT 'bronze_earthquakes' AS table_name, COUNT(*) AS row_count, MAX(ingested_at_utc) AS latest_ingest
# MAGIC FROM geopulse.bronze.bronze_earthquakes
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_weather' AS table_name, COUNT(*) AS row_count, MAX(ingested_at_utc) AS latest_ingest
# MAGIC FROM geopulse.bronze.bronze_weather;

