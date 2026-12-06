"""
Airflow Daily Reconciliation DAG.
Orchestrates scheduled daily close reconciliation, DQ gates, SLA aging, and report publication.
"""

import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "ledgersync",
    "depends_on_past": False,
    "start_date": datetime(2026, 9, 1),
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "daily_reconciliation_dag",
    default_args=default_args,
    description="Daily Payment Reconciliation, DQ Gates, and Auditable Report Generation",
    schedule_interval="0 1 * * *", # Daily at 1:00 AM UTC
    catchup=False,
)

ENV_VARS = {
    "DATABASE_URL": os.getenv("DATABASE_URL", ""),
    "PYTHONPATH": "/opt/airflow/ledgersync",
}

# Task 1: Run Daily Close Snapshot
run_daily_report = BashOperator(
    task_id="run_daily_close_snapshot",
    bash_command="cd /opt/airflow/ledgersync && python -m src.batch.report_runner --date {{ ds }}",
    env=ENV_VARS,
    do_xcom_push=True,
    dag=dag,
)

# Task 2: Data Quality Gates Verification
run_dq_gates = BashOperator(
    task_id="run_data_quality_gates",
    bash_command="cd /opt/airflow/ledgersync && python -m src.batch.dq_checks --run-id {{ task_instance.xcom_pull(task_ids='run_daily_close_snapshot') }}",
    env=ENV_VARS,
    dag=dag,
)

# Task 3: Export Parquet Manifests
export_reports = BashOperator(
    task_id="export_parquet_manifests",
    bash_command="cd /opt/airflow/ledgersync && python -m src.worker.export_worker --once",
    env=ENV_VARS,
    dag=dag,
)

run_daily_report >> run_dq_gates >> export_reports

