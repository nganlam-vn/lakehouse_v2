from datetime import datetime, timezone
from urllib.parse import urlparse
import configparser
import json
import io

from minio import Minio
import pandas as pd
from minio.error import S3Error
from requests import Session
from requests.exceptions import ConnectionError, Timeout, TooManyRedirects, HTTPError
# from pyspark.sql import functions as F

config = configparser.ConfigParser(allow_no_value=True)
config.read('config.ini')

minio_client = Minio(
    endpoint="minio:9000",
    access_key="minio",
    secret_key="minio123",
    secure=False
)
MC_API_KEY = '6c2dae00-3e56-44ff-8943-0cc2e5d52b6d'
CMC_BASE_URL = 'https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/latest'

def upload_json_bytes(data:bytes, object_name:str, bucket_name:str='utelake'):
    """Ingest data into MinIO bucket"""
    # Ensure the bucket exists
    if not minio_client.bucket_exists(bucket_name):
        minio_client.make_bucket(bucket_name)
    
    # Upload the data
    from io import BytesIO
    data_stream = BytesIO(data)
    data_size = len(data)
    
    minio_client.put_object(
        bucket_name=bucket_name,
        object_name=object_name,
        data=data_stream,
        length=data_size,
        content_type='application/json'
    )
    print(f"Data ingested to {bucket_name}/{object_name}")


def fetch_coinmarketcap(limit: int) -> pd.DataFrame:
    """Gọi API CMC và trả về DataFrame"""
    url = CMC_BASE_URL
    params = {"start": "1", "limit": str(limit), "convert": "USD"}
    headers = {
        "Accepts": "application/json",
        "X-CMC_PRO_API_KEY": MC_API_KEY
    }

    sess = Session()
    sess.headers.update(headers)
    try:
        resp = sess.get(url, params=params, timeout=30)
        resp.raise_for_status()
        payload = resp.json()
        if "data" not in payload:
            raise ValueError(f"Unexpected payload: keys={list(payload.keys())}")
        df = pd.json_normalize(payload["data"])
        df["dt_ingested_utc"] = pd.Timestamp.utcnow()
        # df = df.withColumn("cd_bronze_id", F.monotonically_increasing_id().cast("bigint"))
        df["cd_bronze_id"] = range(len(df))
        return df
    except (ConnectionError, Timeout, TooManyRedirects, HTTPError) as e:
        raise RuntimeError(f"CMC request failed: {e}")

def main():
    # 1) Lấy dữ liệu
    df = fetch_coinmarketcap(limit=500)

    # 2) Serialize JSON (records) → bytes
    data_bytes = df.to_json(orient="records", date_format="iso").encode("utf-8")

    # 3) Định danh file theo ngày/giờ, prefix bronze
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    key = f"bronze/coinmarketcap/ts_{ts}.json"

    # 4) Upload vào bucket 'utelake'
    upload_json_bytes(data_bytes, object_name=key, bucket_name="utelake")

if __name__ == "__main__":
    try:
        main()
    except S3Error as e:
        print("MinIO error:", e)
    except Exception as ex:
        print("Error:", ex)