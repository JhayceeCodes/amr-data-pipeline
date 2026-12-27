"""Validation helpers for staged Gold transformation outputs."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from pyspark.sql import SparkSession


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """Results from validating a persisted Gold output."""

    expected_output_rows: int
    persisted_output_rows: int
    persisted_counts_match: bool
    transformation_reconciliation_passed: bool

    @property
    def passed(self) -> bool:
        """Whether all Gold validation checks passed."""

        return (
            self.persisted_counts_match
            and self.transformation_reconciliation_passed
        )


def _get_non_negative_int(
    metrics: Mapping[str, Any],
    key: str,
) -> int:
    """Read and validate a required non-negative integer metric."""

    value = metrics.get(key)

    if value is None:
        raise KeyError(
            f"Required transformation metric is missing: {key}"
        )

    # bool is a subclass of int in Python.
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


def _get_reconciliation_status(
    metrics: Mapping[str, Any],
) -> bool:
    """Read and validate the transformation reconciliation result."""

    if "reconciliation_passed" not in metrics:
        raise KeyError(
            "Required transformation metric is missing: "
            "reconciliation_passed"
        )

    value = metrics["reconciliation_passed"]

    if not isinstance(value, bool):
        raise TypeError(
            "Transformation metric 'reconciliation_passed' "
            "must be a Boolean."
        )

    return value


def validate_staged_output(
    spark: SparkSession,
    gold_path: Path,
    metrics: Mapping[str, Any],
) -> ValidationResult:
    """Validate a persisted Gold dataset.

    Required transformation metrics:

        output_rows
        reconciliation_passed

    The expected output count is compared with the actual persisted
    Parquet row count.

    Transformation reconciliation is supplied by the transformation
    adapter. This avoids imposing a generic input-to-output row-count
    equation on Gold datasets with different join grains.

    Raises:
        TypeError: If metrics or their values have invalid types.
        KeyError: If a required metric is missing.
        ValueError: If a required integer metric is negative.
        FileNotFoundError: If the staged Gold dataset does not exist.
    """

    if not isinstance(metrics, Mapping):
        raise TypeError(
            "metrics must be a mapping of metric names to values."
        )

    expected_output_rows = _get_non_negative_int(
        metrics,
        "output_rows",
    )

    reconciliation_passed = _get_reconciliation_status(metrics)

    gold_path = Path(gold_path)

    if not gold_path.is_dir():
        raise FileNotFoundError(
            f"Staged Gold output does not exist: {gold_path}"
        )

    persisted_output_rows = spark.read.parquet(
        str(gold_path)
    ).count()

    persisted_counts_match = (
        persisted_output_rows == expected_output_rows
    )

    return ValidationResult(
        expected_output_rows=expected_output_rows,
        persisted_output_rows=persisted_output_rows,
        persisted_counts_match=persisted_counts_match,
        transformation_reconciliation_passed=reconciliation_passed,
    )