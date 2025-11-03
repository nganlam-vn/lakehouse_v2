from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta

# Không khởi tạo Spark ở module scope.

# Stage 1: collector (bạn đã có sẵn)
from tasks.ingestion.stage1_collector.coin_collector import main as collect_coin_data
# Stage 2: transformer (đã viết trước đó, tạo Delta từ JSON)
from tasks.ingestion.stage2_delta.coin_delta_transformer import transform_to_delta


def get_spark():
    """
    Tạo SparkSession bên trong task, dùng Delta 3.x + S3A (MinIO).
    """
    import os
    os.environ['JAVA_HOME'] = '/opt/java'    # đã cài Temurin 11 trong image
    # Nếu bạn không cài Spark binary trong image, vẫn OK vì chạy local PySpark.
    # os.environ['SPARK_HOME'] = '/opt/spark'  # chỉ cần nếu bạn có Spark binary

    from pyspark.sql import SparkSession
    builder = (
        SparkSession.builder
        .appName("CryptoPipeline")
        # Delta 3.x
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        # Đọc/ghi MinIO qua S3A
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        # Tài nguyên (tùy môi trường)
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
    )
    return builder.getOrCreate()


def bronze2_job(bronze1_path: str, table_name: str):
    """
    Task Python: khởi tạo SparkSession tại đây rồi gọi transformer.
    """
    spark = get_spark()
    try:
        # Hàm transform_to_delta của bạn tự dùng SparkSession.getOrCreate()
        # Nếu version của bạn KHÔNG tạo Spark bên trong, có thể truyền spark vào hoặc
        # di chuyển logic transform vào đây. Ở đây gọi theo chữ ký đã có sẵn:
        transform_to_delta(bronze1_path=bronze1_path, table_name=table_name)
    finally:
        # Dừng Spark sau khi xong để giải phóng JVM
        spark.stop()


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 10, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='crypto_pipeline',
    default_args=default_args,
    schedule='@daily',
    catchup=False,
    tags=["crypto", "bronze", "delta"]
) as dag:

    bronze1_task = PythonOperator(
        task_id='bronze1_raw_ingest',
        python_callable=collect_coin_data,
        op_kwargs={
            # ví dụ: 'symbols': 'BTC,ETH', 'target_path': 'bronze1/coin_raw'
        },
    )

    bronze2_task = PythonOperator(
        task_id='bronze2_delta_format',
        python_callable=bronze2_job,   # chạy Spark trong task
        op_kwargs={
            'bronze1_path': 'bronze1/coinmarketcap',  # đường dẫn đầu vào từ task trước
            'table_name':  'crypto_prices',
        },
    )

    bronze1_task >> bronze2_task
