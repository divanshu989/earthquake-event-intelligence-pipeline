# Earthquake Event Intelligence Pipeline

A near-real-time batch pipeline that collects earthquake data from the USGS public GeoJSON feed, transforms and analyzes it, stores records in PostgreSQL, and displays insights in Metabase.

## Architecture

1. **Ingestion:** Retrieves the recent USGS earthquake feed and writes raw records to CSV.
2. **Transformation:** Cleans and standardizes records and writes a processed CSV.
3. **Analytics:** Calculates summary metrics and magnitude ranges and writes an analytics CSV.
4. **Database loading:** Loads processed events into PostgreSQL, updating existing records by event ID to prevent duplicates.
5. **Dashboard:** Metabase connects to PostgreSQL to display earthquake metrics.

Airflow orchestrates the tasks on a five-minute schedule. This is scheduled batch polling, not streaming.

## Technology Stack

- Python
- Apache Airflow
- PostgreSQL
- Metabase
- Docker Compose
- GitHub Codespaces
- USGS Earthquake GeoJSON feed

## Repository Structure

```text
.
├── .devcontainer/
├── dags/
│   ├── earthquake_ingestion.py
│   ├── earthquake_transformation.py
│   ├── earthquake_analytics.py
│   └── earthquake_database_loader.py
├── data/
│   ├── raw/
│   ├── processed/
│   └── analytics/
├── docs/
├── .env.example
├── .gitignore
├── docker-compose.yml
└── README.md
```

## Output Files

| File | Description |
|---|---|
| `data/raw/raw_earthquake_events.csv` | Records retrieved from the USGS feed |
| `data/processed/processed_earthquake_events.csv` | Cleaned and standardized records |
| `data/analytics/earthquake_insights.csv` | Summary metrics and magnitude counts |
| PostgreSQL `earthquake_events` table | Persisted event records used by Metabase |

The USGS feed is a rolling recent-events feed, so its contents and row count can change between runs. PostgreSQL retains previously loaded unique events.

## Airflow DAGs

| DAG | Purpose |
|---|---|
| `earthquake_ingestion` | Fetches the USGS feed and writes the raw CSV |
| `earthquake_transformation` | Cleans records and writes the processed CSV |
| `earthquake_analytics` | Calculates metrics and writes the analytics CSV |
| `earthquake_database_loader` | Loads processed records into PostgreSQL |

## Setup

1. Open the repository in GitHub Codespaces with Docker Compose available.
2. Create a local environment file:

   ```bash
   cp .env.example .env
   ```

3. Edit `.env` and set the required database and Airflow values. Use private credentials. **Do not commit or share `.env`.**
4. Start the services:

   ```bash
   docker compose up -d
   ```

5. Initialize Airflow:

   ```bash
   docker compose up airflow-init
   ```

6. Start or refresh the services:

   ```bash
   docker compose up -d
   ```

## Interfaces

Use the forwarded Codespaces ports:

- Airflow: `8080`
- Metabase: `3000`

Sign in to Airflow using the administrator credentials configured in `.env`.

## Metabase Database Connection

Configure a PostgreSQL connection in Metabase:

- **Host:** `postgres`
- **Port:** `5432`
- **Database:** the value of `POSTGRES_DB`
- **Username:** the value of `POSTGRES_USER`
- **Password:** the value of `POSTGRES_PASSWORD`

The dashboard includes total earthquake events, event counts by magnitude, and event counts over time.

## Credentials and Generated Data

Generated CSVs, local environment settings, and runtime files are excluded from Git. `.env.example` is a template and must not contain real passwords or secret keys.

## Project Scope

This educational project demonstrates public-data ingestion, data cleaning, analytics, orchestration, relational storage, and dashboarding. It is not an earthquake prediction or emergency alerting system.

## Data Source

USGS Earthquake Hazards Program: https://earthquake.usgs.gov/earthquakes/feed/