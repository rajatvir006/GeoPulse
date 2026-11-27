# GeoPulse — Project Overview

## Introduction

**GeoPulse** is an end-to-end Data Engineering and Lakehouse intelligence pipeline built for Track A (Earthquake & Weather Alerts). It ingests real-time global seismic events from the **USGS Earthquake GeoJSON API**, enriches each epicenter with live atmospheric conditions from the **Open-Meteo Forecast API**, persists operational records in a **Third Normal Form (3NF)** relational store, implements a **Medallion Architecture (Bronze / Silver / Gold)** with **Delta Lake MERGE** semantics for Databricks, and surfaces interactive situational intelligence through a **Streamlit + Plotly** dashboard.

## Problem Statement

Emergency response teams, infrastructure operators, and disaster-preparedness analysts require immediate visibility into seismic activity alongside local weather conditions at the epicenter (temperature, wind speed, precipitation, and visibility/weather codes). Raw public API feeds arrive as deeply nested GeoJSON and disparate JSON payloads, contain duplicate or revised earthquake events over time, and require strict coordinate validation before downstream analytics.

> **Scientific Note:** Surface weather enrichment provides operational context for field response (e.g., freezing temperatures, high winds, or heavy rain affecting rescue logistics). Weather does **not** cause earthquakes.

## Objectives

1. **Resilient Live Ingestion**: Fetch live USGS GeoJSON and Open-Meteo APIs with timeouts, HTTP status validation, exponential backoff retries, rate-limit handling, coordinate caching, and raw JSON preservation.
2. **3NF Operational Modeling**: Eliminate transitive and partial dependencies across `locations`, `time_records`, `earthquakes`, and `weather_observations` with enforced foreign keys and check constraints.
3. **Idempotent Deduplication**: Safely handle updated USGS earthquake records and repeated pipeline runs via `UPSERT` (`ON CONFLICT DO UPDATE`) in SQLite and `DeltaTable.merge()` in Databricks.
4. **Medallion Lakehouse & Star Schema**: Implement Bronze (raw), Silver (cleaned, validated, enriched), and Gold (`FactEarthquakeWeather` + 5 dimensions) layers in PySpark/Delta Lake and a local Parquet/SQLite runner.
5. **Data Quality Observability**: Validate IDs, coordinates, magnitudes, depths, weather metrics, and enrichment coverage, outputting structured validation reports.
6. **Interactive Analytics**: Provide a Gold-backed Streamlit dashboard with KPI cards, interactive Plotly maps and charts, filters, and one-click live refresh.

