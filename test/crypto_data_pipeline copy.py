from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


# from tasks import coin_collector
# import sys
# from pathlib import Path

# # Add parent directory to Python path
# sys.path.insert(0, str(Path(__file__).parent.parent))
# from tasks.coin_collector import main as collect_coin_data
from coin_collector import main as collect_coin_data  # Direct import

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 10, 1),
    'retries': 5,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'crypto_data_pipeline_v2',
    default_args=default_args,
    description='A simple crypto data pipeline',
    schedule=timedelta(days=1),
    catchup=False,
) as dag:

    bronze_collect_data_task = PythonOperator(
        task_id='001_collect_coin_data',
        python_callable=collect_coin_data,
    )

    silver_collect_data_task = PythonOperator(
        task_id='002_transform_coin_data',
        python_callable=collect_coin_data,
    )


    bronze_collect_data_task >> silver_collect_data_task