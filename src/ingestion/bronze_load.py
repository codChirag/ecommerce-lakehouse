"""Bronze layer: land raw CSVs as Delta tables, untouched except for audit columns.

Design choices
* Everything stays a string - typing and cleaning belong to silver.
* Audit columns added: _ingest_date (from the folder name), _source_file, _ingested_at.
* Idempotent: re-running a batch replaces just those ingest dates (``replaceWhere``),
  so reruns never create duplicates.
* ``mergeSchema`` lets new upstream columns flow in without failing the job.
"""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common import config
from src.common.spark_session import get_spark

log = logging.getLogger("bronze_load")


def read_raw(spark: SparkSession, table: str, dates: list[str] | None) -> DataFrame:
    df = (
        spark.read.option("header", "true")
        .option("escape", '"')
        .csv(config.raw_path(table))  # ingest_date=... folders become a partition column
        .withColumnRenamed("ingest_date", "_ingest_date")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    if dates:
        df = df.filter(F.col("_ingest_date").isin(dates))
    return df


def load_table(spark: SparkSession, table: str, dates: list[str] | None = None) -> int:
    df = read_raw(spark, table, dates).cache()
    batch_dates = sorted(r[0] for r in df.select("_ingest_date").distinct().collect())
    if not batch_dates:
        log.warning("%s: nothing to load", table)
        df.unpersist()
        return 0

    quoted = ", ".join(f"'{d}'" for d in batch_dates)
    rows = df.count()
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_ingest_date IN ({quoted})")
        .option("mergeSchema", "true")
        .partitionBy("_ingest_date")
        .save(config.bronze_path(table))
    )
    df.unpersist()
    log.info("%s: %s rows loaded for %d ingest dates", table, f"{rows:,}", len(batch_dates))
    return rows


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description="Load raw CSV drops into bronze Delta tables")
    p.add_argument("--tables", nargs="*", default=config.TABLES)
    p.add_argument("--dates", nargs="*", help="only these ingest dates (YYYY-MM-DD); default all")
    args = p.parse_args()

    spark = get_spark("bronze_load")
    try:
        for table in args.tables:
            load_table(spark, table, args.dates)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
