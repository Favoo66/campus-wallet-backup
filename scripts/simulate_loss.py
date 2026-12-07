import os
import sys
import boto3

file_key = sys.argv[1]
bucket = os.environ["S3_BUCKET"]
s3 = boto3.client("s3",
                  endpoint_url=os.getenv("S3_ENDPOINT_URL") or "http://localhost:9000")
s3.delete_object(Bucket=bucket, Key=file_key)
print(f"Deleted original object for the recovery exercise: {file_key}")
