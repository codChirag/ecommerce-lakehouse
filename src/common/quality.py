"""Reusable data-quality assertions used by the pipeline quality gate."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    detail: str


def non_empty(name: str, frame: DataFrame) -> CheckResult:
    count = frame.limit(1).count()
    return CheckResult(name, count > 0, f"rows_present={count > 0}")


def unique_key(name: str, frame: DataFrame, columns: Iterable[str]) -> CheckResult:
    columns = list(columns)
    duplicate_count = (
        frame.groupBy(*columns)
        .count()
        .where(F.col("count") > 1)
        .count()
    )
    return CheckResult(name, duplicate_count == 0, f"duplicate_keys={duplicate_count}")


def not_null(name: str, frame: DataFrame, columns: Iterable[str]) -> CheckResult:
    columns = list(columns)
    predicate = None
    for column in columns:
        current = F.col(column).isNull()
        predicate = current if predicate is None else predicate | current
    null_count = frame.where(predicate).count() if predicate is not None else 0
    return CheckResult(name, null_count == 0, f"null_rows={null_count}")


def allowed_values(name: str, frame: DataFrame, column: str, values: set[str]) -> CheckResult:
    invalid = frame.where(~F.col(column).isin(sorted(values))).count()
    return CheckResult(name, invalid == 0, f"invalid_rows={invalid}")


def non_negative(name: str, frame: DataFrame, column: str) -> CheckResult:
    invalid = frame.where(F.col(column) < 0).count()
    return CheckResult(name, invalid == 0, f"negative_rows={invalid}")
