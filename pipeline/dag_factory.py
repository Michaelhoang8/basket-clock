"""Small Airflow factory; importing a DAG does not start Spark or contact Redis."""
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator


def make_dag(dag_id, seconds, script, description):
    root = Path(os.environ.get("PIPELINE_ROOT", "/opt/pipeline"))
    with DAG(
        dag_id=dag_id,
        description=description,
        start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        schedule=timedelta(seconds=seconds),
        catchup=False,
        max_active_runs=1,
        max_active_tasks=1,
        is_paused_upon_creation=True,
        default_args={"owner": "basket-clock", "retries": 1, "retry_delay": timedelta(seconds=5)},
        tags=["basket-clock", "spark", "redis"],
    ) as dag:
        BashOperator(
            task_id="run_job",
            bash_command=f'python "{root / script}"',
            cwd=str(root),
            append_env=True,
            env={"PYTHONPATH": str(root)},
            pool="spark_jobs",
            execution_timeout=timedelta(minutes=10),
        )
    return dag
