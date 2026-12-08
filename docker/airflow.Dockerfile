FROM apache/airflow:3.4.0-python3.12

# The pipeline (ingestion, dbt, Great Expectations) gets its own virtualenv,
# because its dependencies conflict with Airflow's. Airflow calls it via BashOperator.
USER root
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/pipeline-venv \
    && /opt/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
USER airflow
