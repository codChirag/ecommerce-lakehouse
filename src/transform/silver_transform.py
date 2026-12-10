"""Clean, type, and deduplicate bronze Delta tables into silver tables."""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from src.common import config
from src.common.spark_session import get_spark

log = logging.getLogger("silver_transform")


def _trim_strings(frame: DataFrame) -> DataFrame:
    expressions = []
    for column in frame.columns:
        if column.startswith("_"):
            expressions.append(F.col(column))
        else:
            expressions.append(F.trim(F.col(column)).alias(column))
    return frame.select(*expressions)


def _latest(frame: DataFrame, keys: list[str]) -> DataFrame:
    order_columns = [F.col("updated_at").desc_nulls_last()]
    if "_ingested_at" in frame.columns:
        order_columns.append(F.col("_ingested_at").desc_nulls_last())
    window = Window.partitionBy(*keys).orderBy(*order_columns)
    return (
        frame.withColumn("_row_number", F.row_number().over(window))
        .where(F.col("_row_number") == 1)
        .drop("_row_number")
    )


def clean_table(spark: SparkSession, table: str) -> DataFrame:
    frame = _trim_strings(spark.read.format("delta").load(config.bronze_path(table)))

    if table == "customers":
        frame = (
            frame.withColumn("email", F.lower("email"))
            .withColumn("signup_date", F.to_date("signup_date"))
            .withColumn("updated_at", F.to_timestamp("updated_at"))
        )
        keys = ["customer_id"]
    elif table == "products":
        frame = (
            frame.withColumn("price", F.col("price").cast(DecimalType(12, 2)))
            .withColumn("updated_at", F.to_timestamp("updated_at"))
        )
        keys = ["product_id"]
    elif table == "orders":
        frame = (
            frame.withColumn("order_status", F.lower("order_status"))
            .withColumn("order_purchase_ts", F.to_timestamp("order_purchase_ts"))
            .withColumn("order_delivered_ts", F.to_timestamp(F.nullif("order_delivered_ts", F.lit(""))))
            .withColumn("order_estimated_delivery_ts", F.to_timestamp("order_estimated_delivery_ts"))
            .withColumn("updated_at", F.to_timestamp("updated_at"))
        )
        keys = ["order_id"]
    elif table == "order_items":
        frame = (
            frame.withColumn("order_item_id", F.col("order_item_id").cast("int"))
            .withColumn("quantity", F.col("quantity").cast("int"))
            .withColumn("unit_price", F.col("unit_price").cast(DecimalType(12, 2)))
        )
        keys = ["order_id", "order_item_id"]
    elif table == "payments":
        frame = (
            frame.withColumn("installments", F.col("installments").cast("int"))
            .withColumn("payment_value", F.col("payment_value").cast(DecimalType(12, 2)))
        )
        keys = ["order_id", "payment_type"]
    else:
        raise ValueError(f"Unsupported table: {table}")

    return _latest(frame, keys).withColumn("_silver_processed_at", F.current_timestamp())


def transform(spark: SparkSession, tables: list[str] | None = None) -> dict[str, int]:
    results = {}
    for table in tables or config.SILVER_TABLES:
        cleaned = clean_table(spark, table)
        cleaned.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            config.silver_path(table)
        )
        results[table] = cleaned.count()
        log.info("%s: %s silver rows", table, f"{results[table]:,}")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tables", nargs="*", default=config.SILVER_TABLES)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    spark = get_spark("silver_transform")
    try:
        transform(spark, args.tables)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
