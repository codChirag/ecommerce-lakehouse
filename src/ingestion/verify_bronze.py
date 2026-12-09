"""Quick sanity check of the bronze layer: row counts, partitions, Delta history."""
from delta.tables import DeltaTable

from src.common import config
from src.common.spark_session import get_spark


def main() -> None:
    spark = get_spark("verify_bronze")
    try:
        print(f"\n{'table':<14}{'rows':>10}{'ingest days':>14}{'delta versions':>16}")
        print("-" * 54)
        for table in config.TABLES:
            path = config.bronze_path(table)
            df = spark.read.format("delta").load(path)
            days = df.select("_ingest_date").distinct().count()
            versions = DeltaTable.forPath(spark, path).history().count()
            print(f"{table:<14}{df.count():>10,}{days:>14}{versions:>16}")
        print("\nSample orders:")
        spark.read.format("delta").load(config.bronze_path("orders")).show(5, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
