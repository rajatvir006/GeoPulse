# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver Layer Transformation & Data Quality (GeoPulse)
# MAGIC
# MAGIC Reads Bronze Delta tables, flattens nested USGS GeoJSON and Open-Meteo payloads,
# MAGIC standardizes types, deduplicates by `earthquake_id` (keeping latest `updated_time_ms`),
# MAGIC enriches seismic events with weather conditions, applies Data Quality rules,
# MAGIC quarantines invalid rows, and MERGEs valid records into `silver_earthquake_weather`.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "geopulse")
dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("silver_schema", "silver")
dbutils.widgets.text("coord_precision", "2")
dbutils.widgets.text("repo_root", "/Workspace/Repos/geopulse-earthquake-weather-pipeline")

catalog_name = dbutils.widgets.get("catalog_name")
bronze_schema = dbutils.widgets.get("bronze_schema")
silver_schema = dbutils.widgets.get("silver_schema")
coord_precision = int(dbutils.widgets.get("coord_precision"))
repo_root = dbutils.widgets.get("repo_root")

# COMMAND ----------

import sys
if repo_root not in sys.path:
    sys.path.append(repo_root)

from src.processing.silver import build_silver_spark_df, merge_silver_delta_spark

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.{silver_schema}")

# COMMAND ----------

bronze_eq_df = spark.table(f"{catalog_name}.{bronze_schema}.bronze_earthquakes")
bronze_wx_df = spark.table(f"{catalog_name}.{bronze_schema}.bronze_weather")

valid_silver_df, quarantine_df = build_silver_spark_df(
    bronze_eq_df=bronze_eq_df,
    bronze_wx_df=bronze_wx_df,
    coord_precision=coord_precision,
)

# COMMAND ----------

silver_table = f"{catalog_name}.{silver_schema}.silver_earthquake_weather"
quarantine_table = f"{catalog_name}.{silver_schema}.silver_quarantine"

# Upsert valid records into Silver Delta table using MERGE
merge_silver_delta_spark(
    spark=spark,
    silver_df=valid_silver_df,
    target_table=silver_table,
)

# Record quarantined rows for auditability
if quarantine_df.limit(1).count() > 0:
    quarantine_df.write.format("delta").mode("append").saveAsTable(quarantine_table)

# COMMAND ----------

# Compute and display Data Quality metrics
total_valid = spark.table(silver_table).count()
missing_weather = spark.table(silver_table).filter("temperature_c IS NULL").count()
print(f"Silver total valid events: {total_valid}")
print(f"Silver missing weather events: {missing_weather}")
display(spark.table(silver_table).orderBy("event_timestamp_utc", ascending=False).limit(20))

