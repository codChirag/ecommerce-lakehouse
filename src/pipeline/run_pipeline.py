"""Run generation, ingestion, bronze, silver, gold, and quality checks."""
from __future__ import annotations

import argparse
import logging
from datetime import date
from pathlib import Path

from src.common import config
from src.common.spark_session import get_spark
from src.ingestion import bronze_load, upload_raw
from src.ingestion.generate_data import generate
from src.quality.run_checks import run_checks
from src.transform.gold_build import build_gold
from src.transform.silver_transform import transform

log = logging.getLogger("pipeline")


def run(days: int, orders_per_day: int, start_date: date, clean: bool) -> None:
    totals = generate("data/raw", start_date, days, orders_per_day, clean=clean)
    log.info("Generated rows: %s", totals)
    uploaded = upload_raw.upload(Path("data/raw"))
    log.info("Uploaded %d raw files", uploaded)

    spark = get_spark("ecommerce_lakehouse_pipeline")
    try:
        for table in config.TABLES:
            bronze_load.load_table(spark, table)
        transform(spark)
        build_gold(spark)
        results = run_checks(spark)
    finally:
        spark.stop()
    failures = [result for result in results if not result.passed]
    if failures:
        raise RuntimeError(f"Quality gate failed: {len(failures)} check(s)")
    log.info("Pipeline completed with %d quality checks passed", len(results))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--orders-per-day", type=int, default=1000)
    parser.add_argument("--start-date", default="2025-01-01")
    parser.add_argument("--clean", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run(args.days, args.orders_per_day, date.fromisoformat(args.start_date), args.clean)


if __name__ == "__main__":
    main()
