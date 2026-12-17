
import os
from dotenv import load_dotenv
from minio import Minio

load_dotenv()

S3_ENDPOINT = "localhost:9000"

s3_client = Minio(
    S3_ENDPOINT,
    access_key=os.getenv("MINIO_ROOT_USER"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
    secure=False
)

def test_storage_connection():
    buckets = s3_client.list_buckets()

    print("S3 CONNECTION SUCCESSFUL")
    print("\nAVAILABLE BUCKETS:")

    for bucket in buckets:
        print("-", bucket.name)


if __name__ == "__main__":
    test_storage_connection()
