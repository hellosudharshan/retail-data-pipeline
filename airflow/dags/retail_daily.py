"""Daily retail pipeline.

    extract -> validate_raw -> load -> dbt_build -> validate_marts

extract lands Parquet for the day (and any missed days, using the watermark) and
passes the list of days to the next tasks via XCom. validate_raw is the gate: if a
critical check fails, nothing is loaded into DuckDB and the run stops.

Airflow only orchestrates. Each task runs a command in the pipeline's own Python
environment (dbt, Great Expectations and Airflow have conflicting dependencies, so
they are kept apart).

- Schedule: daily. catchup=False; past days are loaded with `make backfill`.
- Retries: 2 for extract, load and dbt (network / file-lock hiccups). 0 for data quality
  checks, because bad data does not fix itself by retrying.
- Alerts: when a task finally fails, a line is written to logs/alerts.log.
"""

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/project")
PYTHON = os.getenv("PIPELINE_PYTHON", "/opt/pipeline-venv/bin/python")
DBT = os.getenv("PIPELINE_DBT", "/opt/pipeline-venv/bin/dbt")
ALERTS_LOG = Path(PROJECT_DIR) / "logs" / "alerts.log"


def alert_on_failure(context):
    ti = context["task_instance"]
    line = (f"{datetime.now():%Y-%m-%d %H:%M:%S} FAILED dag={ti.dag_id} task={ti.task_id} "
            f"logical_date={context['ds']} try={ti.try_number} "
            f"error={str(context.get('exception'))[:300]}\n")
    ALERTS_LOG.parent.mkdir(parents=True, exist_ok=True)
    with ALERTS_LOG.open("a") as f:
        f.write(line)


default_args = {
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": alert_on_failure,
    "cwd": PROJECT_DIR,
}

with DAG(
    dag_id="retail_daily",
    description="Retail sales + weather -> DuckDB star schema",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,  # DuckDB allows one writer at a time
    default_args=default_args,
    tags=["retail", "duckdb", "dbt"],
) as dag:
    days = "{{ ti.xcom_pull(task_ids='extract') }}"  # e.g. "2026-11-29,2026-11-30"

    extract = BashOperator(
        task_id="extract",
        bash_command=f"{PYTHON} -m pipeline.cli extract --date {{{{ ds }}}}",
        retry_delay=timedelta(minutes=2),  # give a slow weather API time to recover
    )
    validate_raw = BashOperator(
        task_id="validate_raw",
        bash_command=f"{PYTHON} -m pipeline.quality raw --dates {days}",
        retries=0,
    )
    load = BashOperator(
        task_id="load",
        bash_command=f"{PYTHON} -m pipeline.cli load --dates {days}",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} build --project-dir dbt --profiles-dir dbt",
    )
    validate_marts = BashOperator(
        task_id="validate_marts",
        bash_command=f"{PYTHON} -m pipeline.quality marts",
        retries=0,
    )

    extract >> validate_raw >> load >> dbt_build >> validate_marts
