import csv
import os
from collections import Counter
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


INPUT_FILE = "/opt/airflow/data/processed/processed_earthquake_events.csv"
OUTPUT_FILE = "/opt/airflow/data/analytics/earthquake_insights.csv"


def generate_earthquake_insights():
    if not os.path.exists(INPUT_FILE):
        raise FileNotFoundError(f"Processed data file not found: {INPUT_FILE}")

    with open(INPUT_FILE, "r", newline="", encoding="utf-8") as csv_file:
        events = list(csv.DictReader(csv_file))

    magnitudes = []
    magnitude_categories = Counter()

    for event in events:
        try:
            magnitude = float(event["magnitude"])
        except (TypeError, ValueError, KeyError):
            continue

        magnitudes.append(magnitude)

        if magnitude < 2:
            magnitude_categories["Below 2.0"] += 1
        elif magnitude < 4:
            magnitude_categories["2.0 to below 4.0"] += 1
        elif magnitude < 5:
            magnitude_categories["4.0 to below 5.0"] += 1
        else:
            magnitude_categories["5.0 or higher"] += 1

    total_events = len(events)

    if magnitudes:
        average_magnitude = round(sum(magnitudes) / len(magnitudes), 2)
        maximum_magnitude = max(magnitudes)
    else:
        average_magnitude = ""
        maximum_magnitude = ""

    insights = [
        {
            "metric": "total_events",
            "value": total_events,
            "category": "all events",
        },
        {
            "metric": "average_magnitude",
            "value": average_magnitude,
            "category": "all events",
        },
        {
            "metric": "maximum_magnitude",
            "value": maximum_magnitude,
            "category": "all events",
        },
    ]

    for category, count in sorted(magnitude_categories.items()):
        insights.append(
            {
                "metric": "event_count",
                "value": count,
                "category": category,
            }
        )

    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as csv_file:
        fieldnames = ["metric", "value", "category"]
        writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(insights)

    print(f"Events analyzed: {total_events}")
    print(f"Saved insights to: {OUTPUT_FILE}")


with DAG(
    dag_id="earthquake_analytics",
    description="Calculate summary insights from processed earthquake events",
    start_date=datetime(2026, 1, 1),
    schedule_interval="*/5 * * * *",
    catchup=False,
    tags=["earthquake", "analytics"],
) as dag:

    calculate_insights = PythonOperator(
        task_id="calculate_earthquake_insights",
        python_callable=generate_earthquake_insights,
    )