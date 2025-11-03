from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

# Ensure the project parent directory is on sys.path so the sibling "tasks" package is importable
import sys
from pathlib import Path

# Add parent directory to Python path
sys.path.insert(0, str(Path(__file__).parent.parent))

from tasks.ingestion.stage1_collector.coin_collector import main as collect_coin_data

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 10, 1),
    'retries': 5,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'crypto_data_pipeline_v1',
    default_args=default_args,
    description='A simple crypto data pipeline',
    schedule=timedelta(days=1),
    catchup=False,
) as dag:

    collect_data_task = PythonOperator(
        task_id='collect_coin_data_v1',
        python_callable=collect_coin_data,
    )

    collect_data_task