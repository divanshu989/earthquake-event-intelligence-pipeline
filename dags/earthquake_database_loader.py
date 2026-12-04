import csv
import os
from datetime import datetime, timezone

import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator


CSV_PATH = "/opt/airflow/data/processed/processed_earthquake_events.csv"


def load_events_to_postgres():
    if not os.path.exists(CSV_PATH):
        raise FileNotFoundError(f"Processed CSV not found: {CSV_PATH}")

    connection = psycopg2.connect(
        host="postgres",
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )

    try:
        with connection.cursor() as cursor:
            with open(CSV_PATH, mode="r", newline="", encoding="utf-8") as csv_file:
                reader = csv.DictReader(csv_file)

                for row in reader:
                    cursor.execute(
                        """
                        INSERT INTO earthquake_events (
                            event_id,
                            event_time,
                            latitude,
                            longitude,
                            depth_km,
                            magnitude,
                            place,
                            event_url
                        )
                        VALUES (
                            %(event_id)s,
                            %(event_time)s,
                            %(latitude)s,
                            %(longitude)s,
                            %(depth_km)s,
                            %(magnitude)s,
                            %(place)s,
                            %(event_url)s
                        )
                        ON CONFLICT (event_id) DO UPDATE SET
                            event_time = EXCLUDED.event_time,
                            latitude = EXCLUDED.latitude,
                            longitude = EXCLUDED.longitude,
                            depth_km = EXCLUDED.depth_km,
                            magnitude = EXCLUDED.magnitude,
                            place = EXCLUDED.place,
                            event_url = EXCLUDED.event_url,
                            loaded_at = CURRENT_TIMESTAMP;
                        """,
                        {
                            "event_id": row["event_id"],
                            "event_time": row["time"],
                            "latitude": row["latitude"],
                            "longitude": row["longitude"],
                            "depth_km": row["depth_km"],
                            "magnitude": row["magnitude"],
                            "place": row["place"],
                            "event_url": row["event_url"],
                        },
                    )

        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


with DAG(
    dag_id="earthquake_database_loader",
    description="Load processed earthquake events into PostgreSQL",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/5 * * * *",
    catchup=False,
    tags=["earthquake", "database"],
) as dag:

    load_events = PythonOperator(
        task_id="load_events_to_postgres",
        python_callable=load_events_to_postgres,
    )