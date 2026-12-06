"""
Airflow Rule Backfill DAG.
Manual trigger DAG for re-evaluating historical snapshots across date ranges when rule logic updates.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

from src.batch.backfill import run_rule_backfill_comparison, validate_backfill_dates

default_args = {
    "owner": "ledgersync",
    "depends_on_past": False,
    "start_date": datetime(2026, 9, 1),
    "retries": 0,
}

dag = DAG(
    "backfill_dag",
    default_args=default_args,
    description="Manual Backfill DAG for Historical Rule Re-evaluation",
    schedule_interval=None,  # Manual trigger only
    catchup=False,
)


def _execute_backfill(**context):
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    ds = context.get("ds")

    start_date, end_date = validate_backfill_dates(
        conf.get("start_date"),
        conf.get("end_date"),
        default_date=ds,
    )
    rules_version = conf.get("rules_version", "v2.1_candidate")
    if not isinstance(rules_version, str) or not rules_version.replace("_", "").replace("-", "").replace(".", "").isalnum():
        raise ValueError("Invalid rules_version identifier.")

    return run_rule_backfill_comparison(rules_version=rules_version)


run_backfill = PythonOperator(
    task_id="run_rule_backfill_comparison",
    python_callable=_execute_backfill,
    provide_context=True,
    dag=dag,
)
