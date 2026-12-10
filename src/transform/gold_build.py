"""Build dimensional and reporting tables from silver Delta tables."""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common import config
from src.common.spark_session import get_spark

log = logging.getLogger("gold_build")


def _read(spark: SparkSession, table: str) -> DataFrame:
    return spark.read.format("delta").load(config.silver_path(table))


def build_fact_orders(spark: SparkSession) -> DataFrame:
    orders = _read(spark, "orders")
    items = (
        _read(spark, "order_items")
        .groupBy("order_id")
        .agg(
            F.sum(F.col("quantity") * F.col("unit_price")).alias("gross_amount"),
            F.sum("quantity").alias("item_quantity"),
        )
    )
    payments = _read(spark, "payments").groupBy("order_id").agg(
        F.sum("payment_value").alias("paid_amount"),
        F.first("payment_type", ignorenulls=True).alias("payment_type"),
    )
    return (
        orders.join(items, "order_id", "left")
        .join(payments, "order_id", "left")
        .fillna({"gross_amount": 0, "item_quantity": 0, "paid_amount": 0})
        .withColumn("order_date", F.to_date("order_purchase_ts"))
        .withColumn("is_cancelled", F.col("order_status") == F.lit("canceled"))
        .withColumn("_gold_processed_at", F.current_timestamp())
    )


def build_gold(spark: SparkSession) -> dict[str, int]:
    customers = _read(spark, "customers")
    products = _read(spark, "products")
    orders = _read(spark, "orders")
    items = _read(spark, "order_items")
    fact_orders = build_fact_orders(spark)

    dim_customers = customers.select(
        "customer_id", "name", "email", "city", "state", "signup_date", "updated_at"
    )
    dim_products = products.select(
        "product_id", "product_name", "category", "price", "updated_at"
    )
    daily_sales = (
        fact_orders.where(~F.col("is_cancelled"))
        .groupBy("order_date")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("gross_amount").alias("gross_sales"),
            F.sum("paid_amount").alias("paid_sales"),
            F.sum("item_quantity").alias("units_sold"),
        )
        .withColumn("average_order_value", F.col("gross_sales") / F.col("order_count"))
    )
    category_sales = (
        items.join(products.select("product_id", "category"), "product_id")
        .join(orders.select("order_id", "order_status", "order_purchase_ts"), "order_id")
        .where(F.col("order_status") != "canceled")
        .withColumn("order_date", F.to_date("order_purchase_ts"))
        .groupBy("order_date", "category")
        .agg(
            F.sum("quantity").alias("units_sold"),
            F.sum(F.col("quantity") * F.col("unit_price")).alias("gross_sales"),
        )
    )

    tables = {
        "dim_customers": dim_customers,
        "dim_products": dim_products,
        "fact_orders": fact_orders,
        "daily_sales": daily_sales,
        "category_sales": category_sales,
    }
    results = {}
    for name, frame in tables.items():
        frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            config.gold_path(name)
        )
        results[name] = frame.count()
        log.info("%s: %s gold rows", name, f"{results[name]:,}")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    spark = get_spark("gold_build")
    try:
        build_gold(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
