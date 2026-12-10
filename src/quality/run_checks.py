"""Run the silver and gold quality gate and exit non-zero on failures."""
from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from src.common import config
from src.common.quality import (
    CheckResult,
    allowed_values,
    non_empty,
    non_negative,
    not_null,
    unique_key,
)
from src.common.spark_session import get_spark

log = logging.getLogger("quality_gate")


def run_checks(spark: SparkSession) -> list[CheckResult]:
    silver = {
        table: spark.read.format("delta").load(config.silver_path(table))
        for table in config.SILVER_TABLES
    }
    gold = {
        table: spark.read.format("delta").load(config.gold_path(table))
        for table in config.GOLD_TABLES
    }
    results = [
        non_empty("customers_not_empty", silver["customers"]),
        not_null("customers_key_not_null", silver["customers"], ["customer_id"]),
        unique_key("customers_key_unique", silver["customers"], ["customer_id"]),
        non_empty("products_not_empty", silver["products"]),
        not_null("products_key_not_null", silver["products"], ["product_id"]),
        unique_key("products_key_unique", silver["products"], ["product_id"]),
        non_empty("orders_not_empty", silver["orders"]),
        not_null("orders_key_not_null", silver["orders"], ["order_id", "customer_id"]),
        unique_key("orders_key_unique", silver["orders"], ["order_id"]),
        allowed_values(
            "orders_status_allowed",
            silver["orders"],
            "order_status",
            {"processing", "invoiced", "shipped", "delivered", "canceled"},
        ),
        not_null("orders_status_not_null", silver["orders"], ["order_status"]),
        not_null("products_price_not_null", silver["products"], ["price"]),
        non_negative("products_price_non_negative", silver["products"], "price"),
        not_null("payments_value_not_null", silver["payments"], ["payment_value"]),
        non_negative("payments_value_non_negative", silver["payments"], "payment_value"),
        non_empty("fact_orders_not_empty", gold["fact_orders"]),
        not_null("fact_orders_key_not_null", gold["fact_orders"], ["order_id"]),
        unique_key("fact_orders_key_unique", gold["fact_orders"], ["order_id"]),
        non_empty("daily_sales_not_empty", gold["daily_sales"]),
    ]
    for result in results:
        log.info("%s %s (%s)", "PASS" if result.passed else "FAIL", result.name, result.detail)
    return results


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    spark = get_spark("quality_gate")
    try:
        results = run_checks(spark)
    finally:
        spark.stop()
    failures = [result for result in results if not result.passed]
    if failures:
        raise SystemExit(f"Quality gate failed: {len(failures)} check(s)")
    print(f"Quality gate passed: {len(results)} checks")


if __name__ == "__main__":
    main()
