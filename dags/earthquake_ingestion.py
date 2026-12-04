import csv
import json
import os
from datetime import datetime, timezone
from urllib.request import Request, urlopen

from airflow import DAG
from airflow.operators.python import PythonOperator


USGS_FEED_URL = (
    "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson"
)

OUTPUT_FILE = "/opt/airflow/data/raw/raw_earthquake_events.csv"


def fetch_earthquake_events():
    # Request the latest earthquake events from USGS.
    request = Request(
        USGS_FEED_URL,
        headers={"User-Agent": "EarthquakeEventIntelligencePipeline/1.0"},
    )

    with urlopen(request, timeout=30) as response:
        feed = json.loads(response.read().decode("utf-8"))

    # Ensure the output directory exists.
    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)

    columns = [
        "event_id",
        "time",
        "latitude",
        "longitude",
        "depth_km",
        "magnitude",
        "place",
        "event_url",
    ]

    # Write the fetched events to a CSV file.
    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=columns)
        writer.writeheader()

        for feature in feed.get("features", []):
            properties = feature.get("properties", {})
            geometry = feature.get("geometry") or {}
            coordinates = geometry.get("coordinates") or [None, None, None]

            event_time = properties.get("time")
            if event_time is not None:
                event_time = datetime.fromtimestamp(
                    event_time / 1000, tz=timezone.utc
                ).isoformat()

            writer.writerow(
                {
                    "event_id": feature.get("id"),
                    "time": event_time,
                    "longitude": coordinates[0],
                    "latitude": coordinates[1],
                    "depth_km": coordinates[2],
                    "magnitude": properties.get("mag"),
                    "place": properties.get("place"),
                    "event_url": properties.get("url"),
                }
            )

    print(f"Saved earthquake events to {OUTPUT_FILE}")


with DAG(
    dag_id="earthquake_ingestion",
    description="Fetch recent earthquake events from the USGS GeoJSON feed",
    start_date=datetime(2026, 1, 1),
    schedule_interval="*/5 * * * *",
    catchup=False,
    tags=["earthquake", "ingestion"],
) as dag:

    fetch_events = PythonOperator(
        task_id="fetch_and_save_events",
        python_callable=fetch_earthquake_events,
    )