"""Central configuration, read from environment variables.

Leave S3_ENDPOINT empty to talk to real AWS S3 (used in the AWS deployment stage).
"""
import os

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "")
AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")

RAW_BUCKET = os.getenv("RAW_BUCKET", "raw")
LAKE_BUCKET = os.getenv("LAKE_BUCKET", "lakehouse")

TABLES = ["customers", "products", "orders", "order_items", "payments"]


def raw_path(table: str) -> str:
    return f"s3a://{RAW_BUCKET}/{table}"


def bronze_path(table: str) -> str:
    return f"s3a://{LAKE_BUCKET}/bronze/{table}"


def silver_path(table: str) -> str:
    return f"s3a://{LAKE_BUCKET}/silver/{table}"


def gold_path(table: str) -> str:
    return f"s3a://{LAKE_BUCKET}/gold/{table}"
