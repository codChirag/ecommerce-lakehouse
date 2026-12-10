"""Central configuration for local MinIO and AWS S3 deployments."""
import os

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "")
AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")

RAW_BUCKET = os.getenv("RAW_BUCKET", "raw")
LAKE_BUCKET = os.getenv("LAKE_BUCKET", "lakehouse")

TABLES = ["customers", "products", "orders", "order_items", "payments"]
SILVER_TABLES = TABLES
GOLD_TABLES = [
    "dim_customers",
    "dim_products",
    "fact_orders",
    "daily_sales",
    "category_sales",
]


def raw_path(table: str) -> str:
    return f"s3a://{RAW_BUCKET}/{table}"


def bronze_path(table: str) -> str:
    return f"s3a://{LAKE_BUCKET}/bronze/{table}"


def silver_path(table: str) -> str:
    return f"s3a://{LAKE_BUCKET}/silver/{table}"


def gold_path(table: str) -> str:
    return f"s3a://{LAKE_BUCKET}/gold/{table}"


def checkpoint_path(name: str) -> str:
    return f"s3a://{LAKE_BUCKET}/_checkpoints/{name}"
