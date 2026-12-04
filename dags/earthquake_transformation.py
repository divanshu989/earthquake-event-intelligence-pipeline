import csv
import os
from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator


INPUT_FILE = "/opt/airflow/data/raw/raw_earthquake_events.csv"
OUTPUT_FILE = "/opt/airflow/data/processed/processed_earthquake_events.csv"


def transform_earthquake_events():
    if not os.path.exists(INPUT_FILE):
        raise FileNotFoundError(f"Raw data file not found: {INPUT_FILE}")

    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)

    required_columns = [
        "event_id",
        "time",
        "latitude",
        "longitude",
        "depth_km",
        "magnitude",
        "place",
        "event_url",
    ]

    processed_events = []
    seen_event_ids = set()

    # Read the raw CSV.
    with open(INPUT_FILE, "r", newline="", encoding="utf-8") as csv_file:
        reader = csv.DictReader(csv_file)

        for row in reader:
            event_id = (row.get("event_id") or "").strip()

            # Skip records without an ID or records already processed.
            if not event_id or event_id in seen_event_ids:
                continue

            try:
                latitude = float(row["latitude"])
                longitude = float(row["longitude"])
                magnitude = float(row["magnitude"])
                depth_km = float(row["depth_km"])
            except (TypeError, ValueError, KeyError):
                # Skip rows with missing or invalid numeric values.
                continue

            # Validate geographic coordinates.
            if not (-90 <= latitude <= 90):
                continue
            if not (-180 <= longitude <= 180):
                continue

            # Standardize the timestamp to UTC.
            try:
                event_time = datetime.fromisoformat(
                    row["time"].replace("Z", "+00:00")
                )

                if event_time.tzinfo is None:
                    event_time = event_time.replace(tzinfo=timezone.utc)

                event_time = event_time.astimezone(timezone.utc).isoformat()
            except (TypeError, ValueError):
                continue

            processed_events.append(
                {
                    "event_id": event_id,
                    "time": event_time,
                    "latitude": latitude,
                    "longitude": longitude,
                    "depth_km": depth_km,
                    "magnitude": magnitude,
                    "place": (row.get("place") or "").strip(),
                    "event_url": (row.get("event_url") or "").strip(),
                }
            )

            seen_event_ids.add(event_id)

    # Write the cleaned records to the processed CSV.
    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(
            csv_file,
            fieldnames=required_columns,
        )
        writer.writeheader()
        writer.writerows(processed_events)

    print(f"Raw records processed: {len(processed_events)}")
    print(f"Saved processed data to: {OUTPUT_FILE}")


with DAG(
    dag_id="earthquake_transformation",
    description="Clean and standardize raw USGS earthquake records",
    start_date=datetime(2026, 1, 1),
    schedule_interval="*/5 * * * *",
    catchup=False,
    tags=["earthquake", "transformation"],
) as dag:

    clean_events = PythonOperator(
        task_id="clean_and_save_events",
        python_callable=transform_earthquake_events,
    )
    