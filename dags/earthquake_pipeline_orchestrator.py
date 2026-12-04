from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


with DAG(
    dag_id="earthquake_pipeline_orchestrator",
    description="Run the earthquake pipeline in the correct order",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["earthquake", "orchestration"],
) as dag:

    run_ingestion = TriggerDagRunOperator(
        task_id="run_ingestion",
        trigger_dag_id="earthquake_ingestion",
        wait_for_completion=True,
        reset_dag_run=True,
    )

    run_transformation = TriggerDagRunOperator(
        task_id="run_transformation",
        trigger_dag_id="earthquake_transformation",
        wait_for_completion=True,
        reset_dag_run=True,
    )

    run_analytics = TriggerDagRunOperator(
        task_id="run_analytics",
        trigger_dag_id="earthquake_analytics",
        wait_for_completion=True,
        reset_dag_run=True,
    )

    run_database_loader = TriggerDagRunOperator(
        task_id="run_database_loader",
        trigger_dag_id="earthquake_database_loader",
        wait_for_completion=True,
        reset_dag_run=True,
    )

    run_ingestion >> run_transformation
    run_transformation >> [run_analytics, run_database_loader]