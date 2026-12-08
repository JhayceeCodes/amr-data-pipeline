
"""Validation helpers for staged Silver transformation outputs."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from pyspark.sql import SparkSession


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """Results from validating persisted Silver and quarantine outputs."""

    input_rows: int
    output_rows: int
    quarantined_rows: int
    duplicate_rows_removed: int
    persisted_silver_rows: int
    persisted_quarantine_rows: int
    persisted_counts_match: bool
    reconciliation_passed: bool

    @property
    def passed(self) -> bool:
        """Whether all persisted-count and reconciliation checks passed."""

        return (
            self.persisted_counts_match
            and self.reconciliation_passed
        )


def _get_non_negative_int(
    metrics: Mapping[str, Any],
    key: str,
    *,
    default: int | None = None,
) -> int:
    """Read and validate a non-negative integer metric."""

    value = metrics.get(key, default)

    if value is None:
        raise KeyError(f"Required transformation metric is missing: {key}")

    # bool is a subclass of int in Python, so reject it explicitly.
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(
            f"Transformation metric '{key}' must be an integer; "
            f"received {type(value).__name__}."
        )

    if value < 0:
        raise ValueError(
            f"Transformation metric '{key}' cannot be negative: {value}"
        )

    return value


def validate_staged_outputs(
    spark: SparkSession,
    silver_path: Path,
    quarantine_path: Path,
    metrics: Mapping[str, Any],
) -> ValidationResult:
    """Validate persisted row counts and reconcile the transformation.

    Expected transformation metrics:

        input_rows
        output_rows
        quarantined_rows

    Optional metric:

        duplicate_rows_removed

    The persisted datasets are read back from their Parquet locations so
    validation reflects what was actually written to storage, rather than
    only the in-memory DataFrame counts.

    This function raises an exception if either staged dataset cannot be
    read or if required metrics are missing or invalid. A failed
    reconciliation is returned in ValidationResult.passed as False.
    """

    if not isinstance(metrics, Mapping):
        raise TypeError("metrics must be a mapping of metric names to values.")

    input_rows = _get_non_negative_int(metrics, "input_rows")
    output_rows = _get_non_negative_int(metrics, "output_rows")
    quarantined_rows = _get_non_negative_int(
        metrics,
        "quarantined_rows",
    )
    duplicate_rows_removed = _get_non_negative_int(
        metrics,
        "duplicate_rows_removed",
        default=0,
    )

    silver_path = Path(silver_path)
    quarantine_path = Path(quarantine_path)

    if not silver_path.exists():
        raise FileNotFoundError(
            f"Staged Silver output does not exist: {silver_path}"
        )

    if not quarantine_path.exists():
        raise FileNotFoundError(
            f"Staged quarantine output does not exist: {quarantine_path}"
        )

    persisted_silver_rows = spark.read.parquet(
        str(silver_path)
    ).count()

    persisted_quarantine_rows = spark.read.parquet(
        str(quarantine_path)
    ).count()

    persisted_counts_match = (
        persisted_silver_rows == output_rows
        and persisted_quarantine_rows == quarantined_rows
    )

    reconciled_rows = (
        duplicate_rows_removed
        + persisted_silver_rows
        + persisted_quarantine_rows
    )

    reconciliation_passed = input_rows == reconciled_rows

    return ValidationResult(
        input_rows=input_rows,
        output_rows=output_rows,
        quarantined_rows=quarantined_rows,
        duplicate_rows_removed=duplicate_rows_removed,
        persisted_silver_rows=persisted_silver_rows,
        persisted_quarantine_rows=persisted_quarantine_rows,
        persisted_counts_match=persisted_counts_match,
        reconciliation_passed=reconciliation_passed,
    )
