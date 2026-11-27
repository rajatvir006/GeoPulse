# System & Medallion Architecture

## End-to-End Data Flow

```mermaid
flowchart LR
    subgraph Sources["External Live APIs"]
        USGS["USGS Earthquake API<br/>all_day.geojson"]
        METEO["Open-Meteo API<br/>/v1/forecast"]
    end

    subgraph Ingestion["Python Ingestion Layer"]
        ING["ingest.py & weather_api.py<br/>Retry + Backoff + Coord Cache"]
    end

    subgraph Landing["Raw Landing Zone"]
        LEQ["landing_zone/earthquakes/<br/>earthquakes_*.json"]
        LWX["landing_zone/weather/<br/>weather_*.json"]
    end

    subgraph Relational["3NF Operational Store"]
        DB["SQLite (geopulse.db)<br/>locations, time_records,<br/>earthquakes, weather_observations"]
    end

    subgraph Medallion["Databricks / Local Medallion Lakehouse"]
        BRZ["Bronze Layer<br/>Raw JSON + Ingestion Timestamp"]
        SLV["Silver Layer<br/>Flattened + Deduplicated + DQ Validated<br/>+ Weather Enriched (MERGE)"]
        GLD["Gold Layer<br/>Star Schema: FactEarthquakeWeather<br/>+ 5 Dimensions + Regional Mart"]
    end

    subgraph Serve["Analytics & Consumption"]
        APP["Streamlit + Plotly Dashboard<br/>KPIs, Maps, Distributions, Filters"]
        SQL["Analytical SQL Queries"]
    end

    USGS --> ING
    METEO --> ING
    ING --> LEQ
    ING --> LWX
    LEQ --> DB
    LWX --> DB
    LEQ --> BRZ
    LWX --> BRZ
    BRZ --> SLV
    SLV --> GLD
    GLD --> APP
    GLD --> SQL
    DB --> APP
```

## Medallion Layer Responsibilities

| Layer | Purpose | Key Operations | Storage Format |
| :--- | :--- | :--- | :--- |
| **Landing Zone** | Immutable raw API snapshots | Timestamped JSON files preserving full API responses | JSON |
| **Bronze** | Auditable raw lakehouse tables | Preserves raw JSON strings/structs, adds `source_file` and `ingested_at_utc` | Delta Table (`bronze_*`) / Parquet |
| **Silver** | Conformed, cleansed & enriched entity table | Flattens GeoJSON, extracts lat/lon/depth, deduplicates on `earthquake_id`, joins Open-Meteo weather on rounded coordinates, enforces DQ rules & quarantines failures | Delta Table (`silver_earthquake_weather`) / Parquet |
| **Gold** | Analytics-ready dimensional Star Schema | Builds `FactEarthquakeWeather`, `DimLocation`, `DimDate`, `DimTime`, `DimMagnitude`, `DimWeather`, and `GoldRegionalSummary` via Delta `MERGE` | Delta Tables / Parquet / SQLite |

