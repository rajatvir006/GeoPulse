# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold Layer Star Schema & Aggregations (GeoPulse)
# MAGIC
# MAGIC Transforms validated Silver Delta data into the analytical Star Schema:
# MAGIC - `DimLocation`
# MAGIC - `DimDate`
# MAGIC - `DimTime`
# MAGIC - `DimMagnitude`
# MAGIC - `DimWeather`
# MAGIC - `FactEarthquakeWeather`
# MAGIC - `GoldRegionalSummary`
# MAGIC
# MAGIC Uses Delta Lake `MERGE` for idempotent incremental updates.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "geopulse")
dbutils.widgets.text("silver_schema", "silver")
dbutils.widgets.text("gold_schema", "gold")
dbutils.widgets.text("repo_root", "/Workspace/Repos/geopulse-earthquake-weather-pipeline")

catalog_name = dbutils.widgets.get("catalog_name")
silver_schema = dbutils.widgets.get("silver_schema")
gold_schema = dbutils.widgets.get("gold_schema")
repo_root = dbutils.widgets.get("repo_root")

# COMMAND ----------

import sys
if repo_root not in sys.path:
    sys.path.append(repo_root)

from src.processing.gold import build_gold_star_schema_spark, merge_gold_delta_spark

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.{gold_schema}")

# COMMAND ----------

silver_df = spark.table(f"{catalog_name}.{silver_schema}.silver_earthquake_weather")
gold_tables = build_gold_star_schema_spark(silver_df)

merge_gold_delta_spark(
    spark=spark,
    tables=gold_tables,
    schema_prefix=f"{catalog_name}.{gold_schema}",
)

# COMMAND ----------

for table_name, df in gold_tables.items():
    full_name = f"{catalog_name}.{gold_schema}.{table_name}"
    cnt = spark.table(full_name).count()
    print(f"{full_name}: {cnt} rows")

# Optimize Fact table for analytical queries
spark.sql(f"OPTIMIZE {catalog_name}.{gold_schema}.FactEarthquakeWeather ZORDER BY (date_sk, magnitude_sk)")

