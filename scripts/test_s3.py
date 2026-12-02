
import os
import boto3
from botocore.config import Config

endpoint = "http://localhost:9000"

client = boto3.client(
    "s3",
    endpoint_url=endpoint,
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    region_name="us-east-1",
    config=Config(
        signature_version="s3v4",
        s3={"addressing_style": "path"},
    ),
)

bucket = "atlas-data-lake"
key = "connectivity-test/hello.txt"
content = b"Atlas Data Platform - S3 connectivity verified!"

# 1. List buckets
response = client.list_buckets()
buckets = [item["Name"] for item in response["Buckets"]]
print("Existing buckets:", buckets)

# 2. Create bucket if needed
if bucket not in buckets:
    client.create_bucket(Bucket=bucket)
    print(f"Created bucket: {bucket}")
else:
    print(f"Bucket already exists: {bucket}")

# 3. Upload test object
client.put_object(
    Bucket=bucket,
    Key=key,
    Body=content,
)
print("Upload: SUCCESS")

# 4. Download and verify
response = client.get_object(Bucket=bucket, Key=key)
downloaded = response["Body"].read()

assert downloaded == content, "Downloaded content mismatch!"
print("Download & verification: SUCCESS")

# 5. Cleanup test object
client.delete_object(Bucket=bucket, Key=key)
print("Test object cleanup: SUCCESS")

print("\nS3 COMPATIBILITY: VERIFIED")
