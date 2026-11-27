# GeoPulse — Earthquake & Weather Intelligence Pipeline

**GeoPulse** is an end-to-end Data Engineering and Lakehouse intelligence project (Track A — Earthquake & Weather Alerts). It ingests live global seismic events from the **USGS Earthquake GeoJSON API**, enriches each epicenter with concurrent surface weather from the **Open-Meteo API**, persists operational records in a **Third Normal Form (3NF)** database, implements a **Medallion Architecture (Bronze / Silver / Gold)** with **Delta Lake MERGE** semantics for Databricks, and delivers interactive analytics via a **Streamlit + Plotly** dashboard.

> **Important Scientific Clarification:** Weather enrichment provides operational situational awareness for emergency response and field logistics. Atmospheric conditions do **not** cause earthquakes.

---

## Table of Contents

1. [Problem Statement & Objectives](#problem-statement--objectives)
2. [Technology Stack](#technology-stack)
3. [System Architecture](#system-architecture)
4. [Repository Structure](#repository-structure)
5. [API Documentation](#api-documentation)
6. [Installation Instructions](#installation-instructions)
7. [Execution Instructions (Local Pipeline)](#execution-instructions-local-pipeline)
8. [Database Schema (3NF & Star Schema)](#database-schema-3nf--star-schema)
9. [Medallion Architecture & Databricks Setup](#medallion-architecture--databricks-setup)
10. [Data Quality & Deduplication Strategy](#data-quality--deduplication-strategy)
11. [Analytical Dashboard](#analytical-dashboard)
12. [Testing & Verification Status](#testing--verification-status)
13. [Future Enhancements](#future-enhancements)

---

## Problem Statement & Objectives

Seismic monitoring feeds emit nested GeoJSON payloads with frequent event revisions (`automatic` -> `reviewed`), missing optional attributes, and irregular coordinate clusters. Emergency planners also need immediate visibility into local surface conditions (temperature, wind speed, precipitation, and visibility) around affected coordinates.

**Objectives:**
- Build a resilient Python ingestion pipeline with HTTP validation, timeouts, exponential backoff retries, `429` rate-limit handling, coordinate caching, and raw JSON preservation.
- Design and populate a 3NF relational database (`locations`, `time_records`, `earthquakes`, `weather_observations`) with idempotent `UPSERT` deduplication.
- Build an analytical Gold Star Schema (`FactEarthquakeWeather` + `DimLocation`, `DimDate`, `DimTime`, `DimMagnitude`, `DimWeather`).
- Implement Bronze, Silver, and Gold Medallion layers with PySpark + Delta Lake `MERGE` and executable Databricks notebooks.
- Enforce automated Data Quality checks and build an interactive Streamlit + Plotly dashboard.

---

## Technology Stack

- **Ingestion & Core Processing:** Python 3, `requests`, `pandas`, `pyarrow`
- **Lakehouse & Distributed Processing:** PySpark, Delta Lake, Databricks (Unity Catalog)
- **Databases & Querying:** SQLite (`sqlite3`), ANSI SQL
- **Visualization:** Streamlit, Plotly
- **Testing & Version Control:** `pytest`, Git / GitHub

---

## System Architecture

```mermaid
flowchart LR
    USGS["USGS GeoJSON API"] --> ING["Python Ingestion<br/>Retry + Backoff + Cache"]
    METEO["Open-Meteo API"] --> ING
    ING --> LAND["Landing Zone<br/>Timestamped Raw JSON"]
    LAND --> RDBMS["3NF SQLite Store<br/>UPSERT Deduplication"]
    LAND --> BRONZE["Bronze Layer<br/>Raw Delta / Parquet"]
    BRONZE --> SILVER["Silver Layer<br/>Flatten + DQ + Weather Join"]
    SILVER --> GOLD["Gold Layer<br/>Star Schema + Regional Mart"]
    GOLD --> DASH["Streamlit + Plotly Dashboard"]
```

Detailed diagrams and documentation are in [docs/architecture.md](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/docs/architecture.md).

---

## Repository Structure

```text
geopulse-earthquake-weather-pipeline/
├── src/
│   ├── ingestion/
│   │   ├── ingest.py           # Live USGS GeoJSON ingestion & orchestrator
│   │   ├── weather_api.py      # Open-Meteo client with coordinate caching
│   │   └── utils.py            # HTTP retries, exponential backoff, logging, JSON helpers
│   ├── processing/
│   │   ├── bronze.py           # Bronze ingestion (Local Parquet + PySpark/Delta)
│   │   ├── silver.py           # Silver flattening, enrichment, MERGE (Local + PySpark/Delta)
│   │   ├── gold.py             # Gold Star Schema builder & MERGE (Local + PySpark/Delta)
│   │   └── validation.py       # Data quality validation & JSON reporting
│   ├── database/
│   │   └── load_data.py        # 3NF SQLite loader + Star Schema SQLite materializer
│   └── dashboard/
│       └── app.py              # Streamlit + Plotly analytical dashboard
├── sql/
│   ├── create_tables.sql       # Master DDL (3NF + Star Schema)
│   ├── normalized_schema.sql   # 3NF operational tables
│   ├── star_schema.sql         # Gold Star Schema tables
│   └── analytical_queries.sql  # Executive & exploratory analytical SQL queries
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformation.py
│   ├── 03_gold_star_schema.py
│   └── 04_analytics.py
├── landing_zone/
│   ├── earthquakes/            # Timestamped raw USGS GeoJSON + sample_earthquakes.json
│   └── weather/                # Timestamped raw Open-Meteo JSON + sample_weather.json
├── docs/
│   ├── project_overview.md
│   ├── architecture.md
│   ├── er_diagram.md
│   ├── star_schema.md
│   ├── deduplication_strategy.md
│   └── data_dictionary.md
├── tests/
│   ├── test_ingestion.py
│   └── test_transformations.py
├── requirements.txt
├── .gitignore
└── README.md
```

---

## API Documentation

| API | Endpoint | Purpose | Key Attributes Extracted |
| :--- | :--- | :--- | :--- |
| **USGS Earthquake Hazards** | `https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson` | Live seismic events (past 24h) | `id`, `mag`, `magType`, `place`, `time`, `updated`, `longitude`, `latitude`, `depth_km`, `tsunami`, `alert`, `sig`, `status`, `url` |
| **Open-Meteo Forecast** | `https://api.open-meteo.com/v1/forecast` | Live current weather per rounded coordinate | `temperature_2m`, `relative_humidity_2m`, `wind_speed_10m`, `wind_direction_10m`, `surface_pressure`, `precipitation`, `weather_code`, `is_day` |

---

## Installation Instructions

```bash
git clone <your-repo-url>
cd geopulse-earthquake-weather-pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

> **Note:** `pyspark` and `delta-spark` require Java 8/11/17 if executed locally; on Databricks, Spark and Delta Lake are preinstalled on the cluster runtime.

---

## Execution Instructions (Local Pipeline)

Run each stage from the repository root (`geopulse-earthquake-weather-pipeline/`):

```bash
# 1. Fetch live USGS earthquakes and Open-Meteo weather into landing_zone/
python3 -m src.ingestion.ingest

# 2. Load raw JSON into the 3NF SQLite database & materialize Star Schema tables
python3 -m src.database.load_data

# 3. Run the Medallion pipeline locally (Bronze -> Silver + DQ Validation -> Gold Star Schema)
python3 -m src.processing.bronze --engine local
python3 -m src.processing.silver --engine local
python3 -m src.processing.gold --engine local

# 4. Run analytical SQL queries on the SQLite database
sqlite3 -header -column data/geopulse.db < sql/analytical_queries.sql

# 5. Launch the Streamlit dashboard
streamlit run src/dashboard/app.py
```

---

## Database Schema (3NF & Star Schema)

### 3NF Operational Schema
- **`locations`**: `location_id` (PK), unique `(latitude, longitude)`, rounded grid coords, `place_description`, `region`.
- **`time_records`**: `time_id` (PK), unique `timestamp_utc`, `date_utc`, `year`, `month`, `day`, `hour`, `minute`, `day_of_week`, `is_weekend`.
- **`earthquakes`**: `earthquake_id` (PK), `location_id` (FK), `time_id` (FK), `magnitude`, `mag_type`, `depth_km`, `tsunami_flag`, `alert_level`, `significance`, `status`, `event_url`, `updated_at_utc`, `ingested_at_utc`.
- **`weather_observations`**: `weather_id` (PK), `location_id` (FK), `time_id` (FK), `UNIQUE(location_id, time_id)`, atmospheric metrics.

See [docs/er_diagram.md](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/docs/er_diagram.md).

### Gold Star Schema
- **Fact Table:** `FactEarthquakeWeather` (Grain: 1 row per unique `earthquake_id` enriched with concurrent surface weather).
- **Dimensions:** `DimLocation`, `DimDate`, `DimTime`, `DimMagnitude`, `DimWeather`.

See [docs/star_schema.md](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/docs/star_schema.md) and [docs/data_dictionary.md](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/docs/data_dictionary.md).

---

## Medallion Architecture & Databricks Setup

### Importing & Running on Databricks

1. **Create Compute Cluster:**
   - Use **Databricks Runtime 14.3 LTS** or **15.4 LTS** (Python 3.10+/3.11+, Spark 3.5+, Delta Lake preconfigured).
   - Enable Unity Catalog access (Single User or Shared access mode).
2. **Import Repository:**
   - In Databricks Workspace, go to **Workspace -> Repos -> Add Repo** and link your GitHub repository URL.
3. **Configure Catalog, Schemas & Landing Storage:**
   - Create a Unity Catalog volume or cloud storage mount for landing files, e.g.:
     ```sql
     CREATE CATALOG IF NOT EXISTS geopulse;
     CREATE SCHEMA IF NOT EXISTS geopulse.landing;
     CREATE VOLUME IF NOT EXISTS geopulse.landing.raw;
     ```
   - Upload `landing_zone/earthquakes/` and `landing_zone/weather/` JSON files into `/Volumes/geopulse/landing/raw/earthquakes/` and `/Volumes/geopulse/landing/raw/weather/` (or point `landing_base_path` widget to your ADLS/S3/DBFS path).
4. **Execute Notebooks in Sequence (or configure as a Databricks Workflow Job):**
   1. [notebooks/01_bronze_ingestion.py](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/notebooks/01_bronze_ingestion.py) — Ingests raw JSON into `geopulse.bronze.*` Delta tables using `MERGE`.
   2. [notebooks/02_silver_transformation.py](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/notebooks/02_silver_transformation.py) — Flattens GeoJSON, deduplicates, enriches weather, quarantines bad rows, and `MERGE`s into `geopulse.silver.silver_earthquake_weather`.
   3. [notebooks/03_gold_star_schema.py](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/notebooks/03_gold_star_schema.py) — Builds and `MERGE`s `FactEarthquakeWeather`, dimensions, and `GoldRegionalSummary` in `geopulse.gold.*`, then runs `OPTIMIZE ... ZORDER BY`.
   4. [notebooks/04_analytics.py](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/notebooks/04_analytics.py) — Executes executive SQL analytics against Gold Delta tables.

---

## Data Quality & Deduplication Strategy

- **Data Quality Checks** ([src/processing/validation.py](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/src/processing/validation.py)):
  - Rejects/quarantines null `earthquake_id`, invalid `latitude` (`[-90, 90]`) or `longitude` (`[-180, 180]`), out-of-range `magnitude` (`[-2.0, 10.5]`), invalid `depth_km` (`[-10.0, 1000.0]`), and invalid weather metrics (temperature `[-95, 65]°C`, humidity `[0, 100]%`, wind `[0, 500] km/h`, surface pressure `[300, 1100] hPa`).
  - Tracks missing weather enrichment coverage and writes timestamped JSON validation reports to `data/validation/`.
- **Deduplication**:
  - See [docs/deduplication_strategy.md](file:///Users/simran/Desktop/weather-alerts/geopulse-earthquake-weather-pipeline/docs/deduplication_strategy.md).

---

## Analytical Dashboard

Run `streamlit run src/dashboard/app.py` to launch the interactive dashboard featuring:
- **KPI Cards:** Total Earthquakes, Average Magnitude, Maximum Magnitude, Average Depth (km), Tsunami Alerts.
- **Interactive Plotly Visualizations:** Global seismic map, magnitude distribution, hourly timeline, magnitude vs. depth scatter, regional hotspot bar chart, surface temperature distribution, and humidity vs. wind speed analysis.
- **Interactive Controls:** UTC date range, magnitude slider, region multiselect, tsunami-only toggle, recent events table with clickable USGS URLs, and a **Refresh Live Data** button.

---

## Testing & Verification Status

Run the unit test suite locally:

```bash
pytest -v
```

### Verification Scope (Transparent Status)
- **Locally Executed & Verified:**
  - Live API ingestion against USGS (`all_day.geojson`) and Open-Meteo (`/v1/forecast`) saving raw JSON files in `landing_zone/`.
  - 3NF SQLite loading, idempotent `UPSERT` deduplication across repeated runs, and Star Schema SQLite materialization + `sql/analytical_queries.sql`.
  - Local Medallion pipeline (`bronze.py`, `silver.py`, `gold.py` with `--engine local`) and `validation.py` DQ report generation.
  - Streamlit dashboard (`src/dashboard/app.py`) startup and rendering checks.
  - Unit tests (`tests/test_ingestion.py`, `tests/test_transformations.py`).
- **Requires Databricks / Spark+Java Runtime (Not Executed Locally):**
  - `notebooks/01_bronze_ingestion.py` through `04_analytics.py` and the `--engine spark` Delta Lake `MERGE` functions in `src/processing/` require a Databricks workspace or a local JVM + Spark + Delta runtime (unavailable in this local environment). All Python files and notebooks are syntax-verified.

---

## Future Enhancements

- Add Databricks Auto Loader (`cloudFiles`) streaming ingestion for continuous micro-batch processing.
- Integrate historical Open-Meteo archive endpoints for backfilling multi-year earthquake catalogs.
- Add alerting webhooks (Slack / email) when `magnitude >= 6.0` or `tsunami_flag == 1`.
- Containerize the local pipeline and Streamlit dashboard with Docker and add GitHub Actions CI for `pytest`.

