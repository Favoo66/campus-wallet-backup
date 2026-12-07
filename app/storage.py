import hashlib
import boto3
from .config import settings

s3 = boto3.client(
    "s3",
    endpoint_url=settings.s3_endpoint_url,
)

def put_bytes(key, data):
    s3.put_object(Bucket=settings.s3_bucket, Key=key, Body=data)
    return hashlib.sha256(data).hexdigest()

def get_bytes(key):
    response = s3.get_object(Bucket=settings.s3_bucket, Key=key)
    return response["Body"].read()

def copy_object(source_key, destination_key):
    s3.copy_object(
        Bucket=settings.s3_bucket,
        Key=destination_key,
        CopySource={"Bucket": settings.s3_bucket, "Key": source_key},
    )

def delete_object(key):
    s3.delete_object(Bucket=settings.s3_bucket, Key=key)
