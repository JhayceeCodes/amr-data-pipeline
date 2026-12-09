
"""Shared metrics helpers for Silver transformations."""

from collections.abc import Mapping
from typing import Any


STANDARD_METRIC_KEYS = {
    "input_rows",
    "deduplicated_rows",
    "duplicate_rows_removed",
    "output_rows",
    "quarantined_rows",
    "null_placeholders_converted_total",
    "null_placeholders_converted",
}


def _validate_non_negative_integer(
    name: str,
    value: int,
) -> None:
    """Validate that a metric count is a non-negative Python integer."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(
            f"{name} must be an integer, got {type(value).__name__}."
        )

    if value < 0:
        raise ValueError(
            f"{name} cannot be negative."
        )


def build_row_metrics(
    *,
    input_rows: int,
    output_rows: int,
    quarantined_rows: int,
    null_placeholders_converted: Mapping[str, int],
    duplicate_rows_removed: int = 0,
    extra_metrics: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build consistent Silver metrics and validate row reconciliation.

    Row reconciliation follows:

        input_rows =
            duplicate_rows_removed
            + output_rows
            + quarantined_rows

    Placeholder counts represent exact 'Null' values converted to SQL NULL.
    Transformation-specific metrics can be supplied through extra_metrics.

    Raises:
        TypeError: If a count is not an integer or a metrics mapping is invalid.
        ValueError: If counts are negative or extra metrics overwrite
            standard metric keys.
        RuntimeError: If row reconciliation fails.
    """
    row_counts = {
        "input_rows": input_rows,
        "output_rows": output_rows,
        "quarantined_rows": quarantined_rows,
        "duplicate_rows_removed": duplicate_rows_removed,
    }

    for name, count in row_counts.items():
        _validate_non_negative_integer(name, count)

    if duplicate_rows_removed > input_rows:
        raise ValueError(
            "Duplicate rows removed cannot exceed input rows."
        )

    if not isinstance(null_placeholders_converted, Mapping):
        raise TypeError(
            "null_placeholders_converted must be a mapping."
        )

    for column, count in null_placeholders_converted.items():
        if not isinstance(column, str) or not column:
            raise TypeError(
                "Placeholder metric column names must be non-empty strings."
            )

        _validate_non_negative_integer(
            f"Placeholder count for '{column}'",
            count,
        )

    placeholder_counts = {
        column: count
        for column, count in null_placeholders_converted.items()
        if count > 0
    }

    deduplicated_rows = input_rows - duplicate_rows_removed

    expected_rows = (
        duplicate_rows_removed
        + output_rows
        + quarantined_rows
    )

    if input_rows != expected_rows:
        raise RuntimeError(
            "Silver row reconciliation failed: "
            f"input={input_rows}, "
            f"duplicates_removed={duplicate_rows_removed}, "
            f"output={output_rows}, "
            f"quarantined={quarantined_rows}"
        )

    metrics: dict[str, Any] = {
        "input_rows": input_rows,
        "deduplicated_rows": deduplicated_rows,
        "duplicate_rows_removed": duplicate_rows_removed,
        "output_rows": output_rows,
        "quarantined_rows": quarantined_rows,
        "null_placeholders_converted_total": sum(
            placeholder_counts.values()
        ),
        "null_placeholders_converted": placeholder_counts,
    }

    if extra_metrics is not None:
        if not isinstance(extra_metrics, Mapping):
            raise TypeError(
                "extra_metrics must be a mapping."
            )

        extra_keys = set(extra_metrics)

        invalid_keys = {
            key
            for key in extra_keys
            if not isinstance(key, str) or not key
        }

        if invalid_keys:
            raise TypeError(
                "Extra metric names must be non-empty strings."
            )

        conflicting_keys = extra_keys & STANDARD_METRIC_KEYS

        if conflicting_keys:
            raise ValueError(
                "Extra metrics cannot overwrite standard metric keys: "
                f"{sorted(conflicting_keys)}"
            )

        metrics.update(extra_metrics)

    return metrics
