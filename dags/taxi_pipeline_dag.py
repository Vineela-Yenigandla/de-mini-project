# dags/taxi_pipeline_dag.py
"""
Airflow DAG for NYC Taxi pipeline.
Runs daily. Downloads data, transforms, loads, validates output.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    'owner':           'data_engineering',
    'depends_on_past': False,
    'email':           ['de-team@company.com'],
    'email_on_failure': True,
    'retries':         2,
    'retry_delay':     timedelta(minutes=5),
}

def download_data(**kwargs):
    """Download NYC taxi data."""
    import sys
    sys.path.insert(0, '/opt/airflow/spark-project-1')
    from src.extract import download_taxi_data
    path = download_taxi_data(force=False)
    kwargs['ti'].xcom_push(key='data_path', value=str(path))
    return str(path)

def validate_output(**kwargs):
    """Validate that output files were created."""
    from pathlib import Path
    import logging
    logger = logging.getLogger(__name__)

    trips_path   = Path('output/trips')
    summary_path = Path('output/summary')

    if not trips_path.exists():
        raise FileNotFoundError(f"Trips output missing: {trips_path}")
    if not summary_path.exists():
        raise FileNotFoundError(f"Summary output missing: {summary_path}")

    parquet_files = list(trips_path.rglob('*.parquet'))
    if not parquet_files:
        raise ValueError("No Parquet files found in trips output")

    logger.info(f"Validation passed: {len(parquet_files)} Parquet files found")

with DAG(
    dag_id='nyc_taxi_pipeline',
    default_args=default_args,
    description='Daily NYC Taxi data pipeline',
    schedule_interval='0 2 * * *',    # 2am every day
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['taxi', 'pyspark', 'daily'],
) as dag:

    # Task 1: Download raw data
    task_download = PythonOperator(
        task_id='download_taxi_data',
        python_callable=download_data,
        sla=timedelta(hours=1),
    )

    # Task 2: Run PySpark transformation
    task_transform = BashOperator(
        task_id='run_pyspark_pipeline',
        bash_command='''
            cd /opt/airflow/spark-project-1 &&
            source venv/bin/activate &&
            python -m src.pipeline
        ''',
        sla=timedelta(hours=2),
    )

    # Task 3: Validate output
    task_validate = PythonOperator(
        task_id='validate_output',
        python_callable=validate_output,
    )

    # Task 4: Notify completion
    task_notify = BashOperator(
        task_id='notify_completion',
        bash_command='echo "NYC Taxi pipeline complete for {{ ds }}"',
    )

    # Dependencies
    task_download >> task_transform >> task_validate >> task_notify