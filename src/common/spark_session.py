"""One place to build a Delta-enabled SparkSession for local or AWS runs."""
import os

from pyspark.sql import SparkSession

from src.common import config


def get_spark(app_name: str = "ecommerce-lakehouse") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        # Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Keep partition values (e.g. ingest_date=2025-01-01) as plain strings
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        # Small local dataset: fewer shuffle partitions is much faster
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        # S3A
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )

    if config.S3_ENDPOINT:  # MinIO / custom S3-compatible endpoint
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", config.S3_ENDPOINT)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.access.key", config.AWS_ACCESS_KEY_ID)
            .config("spark.hadoop.fs.s3a.secret.key", config.AWS_SECRET_ACCESS_KEY)
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
        )
    else:  # real AWS: use the default credential chain (env vars, profile, IAM role)
        builder = builder.config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
