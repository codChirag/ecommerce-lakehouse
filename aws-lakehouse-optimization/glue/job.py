"""AWS Glue Spark job for the raw -> curated -> analytics lakehouse."""
from __future__ import annotations

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import SparkContext, StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType


EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("event_type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("event_ts", TimestampType(), True),
        StructField("city", StringType(), True),
    ]
)


def configure_spark(spark: SparkSession) -> None:
    """Set Delta and adaptive-query settings used by the Glue job."""
    spark.conf.set("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    spark.conf.set("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.conf.set("spark.sql.shuffle.partitions", "200")


def read_raw(spark: SparkSession, raw_path: str) -> DataFrame:
    return spark.read.schema(EVENT_SCHEMA).json(raw_path)


def clean_events(raw: DataFrame) -> DataFrame:
    """Normalise values and keep one record per event id."""
    return (
        raw.select(
            F.trim("event_id").alias("event_id"),
            F.trim("order_id").alias("order_id"),
            F.trim("customer_id").alias("customer_id"),
            F.lower(F.trim("event_type")).alias("event_type"),
            F.col("amount").cast("double"),
            F.col("event_ts").cast("timestamp"),
            F.initcap(F.trim("city")).alias("city"),
        )
        .where(F.col("event_id").isNotNull())
        .where(F.col("order_id").isNotNull())
        .where(F.col("amount") >= 0)
        .withColumn("event_date", F.to_date("event_ts"))
        .dropDuplicates(["event_id"])
    )


def _dates(frame: DataFrame) -> list[str]:
    return [row.event_date.isoformat() for row in frame.select("event_date").distinct().collect()]


def write_curated(frame: DataFrame, curated_path: str) -> None:
    dates = _dates(frame)
    if not dates:
        raise ValueError("No valid event dates were found in the input batch")
    predicate = "event_date IN (" + ",".join(f"'{value}'" for value in dates) + ")"
    (
        frame.repartition("event_date")
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", predicate)
        .partitionBy("event_date")
        .save(curated_path)
    )


def build_daily_sales(frame: DataFrame) -> DataFrame:
    return (
        frame.groupBy("event_date", "city")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("amount").alias("gross_sales"),
        )
        .withColumn("average_order_value", F.col("gross_sales") / F.col("order_count"))
    )


def write_analytics(frame: DataFrame, analytics_path: str) -> None:
    (
        build_daily_sales(frame)
        .repartition("event_date")
        .write.mode("overwrite")
        .partitionBy("event_date")
        .parquet(analytics_path)
    )


def quality_gate(spark: SparkSession, curated_path: str) -> None:
    curated = spark.read.format("delta").load(curated_path)
    if curated.limit(1).count() == 0:
        raise ValueError("Quality gate failed: curated table is empty")
    if curated.where(F.col("event_id").isNull()).limit(1).count() > 0:
        raise ValueError("Quality gate failed: event_id contains nulls")
    if curated.groupBy("event_id").count().where(F.col("count") > 1).limit(1).count() > 0:
        raise ValueError("Quality gate failed: duplicate event_id values")
    if curated.where(F.col("amount") < 0).limit(1).count() > 0:
        raise ValueError("Quality gate failed: negative amounts")


def run_etl(spark: SparkSession, raw_bucket: str, curated_bucket: str, analytics_bucket: str) -> None:
    raw = read_raw(spark, f"s3://{raw_bucket}/orders/")
    curated = clean_events(raw).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        write_curated(curated, f"s3://{curated_bucket}/delta/orders")
        write_analytics(curated, f"s3://{analytics_bucket}/daily_sales")
    finally:
        curated.unpersist()


def main() -> None:
    args = getResolvedOptions(
        sys.argv,
        ["JOB_NAME", "RAW_BUCKET", "CURATED_BUCKET", "ANALYTICS_BUCKET", "STAGE"],
    )
    context = GlueContext(SparkContext.getOrCreate())
    spark = context.spark_session
    configure_spark(spark)
    job = Job(context)
    job.init(args["JOB_NAME"], args)
    if args["STAGE"] == "etl":
        run_etl(spark, args["RAW_BUCKET"], args["CURATED_BUCKET"], args["ANALYTICS_BUCKET"])
    elif args["STAGE"] == "quality":
        quality_gate(spark, f"s3://{args['CURATED_BUCKET']}/delta/orders")
    else:
        raise ValueError(f"Unsupported STAGE: {args['STAGE']}")
    job.commit()


if __name__ == "__main__":
    main()
