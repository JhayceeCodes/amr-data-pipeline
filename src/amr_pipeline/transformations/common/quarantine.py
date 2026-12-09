
"""Shared quarantine helpers for Silver transformations."""

from collections.abc import Mapping, Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def build_rejection_reasons(
    conditions: Mapping[str, Column],
) -> Column:
    """Build an array of rejection reasons for conditions that are true.

    Args:
        conditions: Mapping of rejection reason names to Spark boolean
            expressions. A reason is included when its condition is true.
    """
    if not conditions:
        return F.array().cast("array<string>")

    return F.filter(
        F.array(
            *[
                F.when(condition, F.lit(reason))
                for reason, condition in conditions.items()
            ]
        ),
        lambda reason: reason.isNotNull(),
    )


def add_raw_columns(
    source: DataFrame,
    columns: Sequence[str] | None = None,
) -> DataFrame:
    """Add _raw_ columns preserving the original source values.

    Raises:
        ValueError: If a selected source column is missing, selected
            columns contain duplicates, or a generated raw-column name
            already exists.
    """
    selected_columns = (
        list(columns)
        if columns is not None
        else source.columns
    )

    if len(selected_columns) != len(set(selected_columns)):
        raise ValueError(
            "Selected columns must not contain duplicates."
        )

    missing_columns = set(selected_columns) - set(source.columns)

    if missing_columns:
        raise ValueError(
            "Cannot preserve missing source columns: "
            f"{sorted(missing_columns)}"
        )

    raw_column_names = {
        f"_raw_{column}"
        for column in selected_columns
    }

    collisions = raw_column_names & set(source.columns)

    if collisions:
        raise ValueError(
            "Raw-column names would collide with existing source "
            f"columns: {sorted(collisions)}"
        )

    expressions = [
        F.col(column)
        for column in source.columns
    ]

    expressions.extend(
        F.col(column).alias(f"_raw_{column}")
        for column in selected_columns
    )

    return source.select(*expressions)


def select_quarantine_rows(
    assessed: DataFrame,
    source_columns: Sequence[str],
    *,
    reasons_column: str = "rejection_reasons",
) -> DataFrame:
    """Select rejected rows with original source values and rejection reasons.

    The output contains the original source columns in the supplied order,
    followed by the rejection-reasons column.
    """
    selected_columns = list(source_columns)

    if len(selected_columns) != len(set(selected_columns)):
        raise ValueError(
            "Source columns must not contain duplicates."
        )

    if reasons_column in selected_columns:
        raise ValueError(
            f"Reasons column '{reasons_column}' cannot also be a source column."
        )

    required_raw_columns = {
        f"_raw_{column}"
        for column in selected_columns
    }

    required_columns = required_raw_columns | {reasons_column}
    missing_columns = required_columns - set(assessed.columns)

    if missing_columns:
        raise ValueError(
            "Cannot construct quarantine output; missing columns: "
            f"{sorted(missing_columns)}"
        )

    rejected = assessed.filter(
        F.size(F.col(reasons_column)) > 0
    )

    return rejected.select(
        *[
            F.col(f"_raw_{column}").alias(column)
            for column in selected_columns
        ],
        F.col(reasons_column),
    )
