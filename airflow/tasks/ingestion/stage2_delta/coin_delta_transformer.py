from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import SparkSession

def transform_to_delta(bronze1_path: str, table_name: str):
    """
    Transform Bronze stage 1 (raw JSON) → Bronze stage 2 (Delta format).
    - Đọc JSON từ MinIO/S3.
    - Thêm metadata cột ingestion_time, source_file.
    - Ghi ra định dạng Delta.
    """
    import os
    os.environ['JAVA_HOME'] = '/opt/java'    # đã cài Temurin 11 trong image
    spark = (
        SparkSession.builder
        .appName("coin_bronze_delta_transform")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )

    # Đọc dữ liệu JSON từ bronze1
    bronze1_df = spark.read.json(f"s3a://utelake/{bronze1_path}")

    # Thêm cột metadata + năm tháng nếu chưa có
    bronze2_df = (
        bronze1_df
        .withColumn("bronze_ingestion_timestamp", F.current_timestamp())
        .withColumn("bronze_source_file", F.input_file_name())
        .withColumn("year", F.year(F.current_timestamp()))
        .withColumn("month", F.month(F.current_timestamp()))
    )

    # Ghi ra Delta (bronze2)
    bronze2_path = f"s3a://utelake/bronze2/{table_name}"

    (
        bronze2_df.write
        .format("delta")
        .mode("append")
        .partitionBy("year", "month")
        .save(bronze2_path)
    )

    spark.stop()
    return bronze2_path
