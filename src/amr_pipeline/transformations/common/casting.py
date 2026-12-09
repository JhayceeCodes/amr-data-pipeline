
"""Shared safe-casting expressions for Silver transformations."""

from pyspark.sql import Column
from pyspark.sql import functions as F


TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ssXXX"


def _quote_identifier(column: str) -> str:
    """Safely quote a Spark SQL column identifier."""
    if not isinstance(column, str) or not column:
        raise ValueError("Column name must be a non-empty string.")

    escaped_column = column.replace("`", "``")
    return f"`{escaped_column}`"


def try_cast_bigint(column: str) -> Column:
    """Safely cast a column to BIGINT, returning NULL on invalid input."""
    identifier = _quote_identifier(column)
    return F.expr(f"try_cast({identifier} AS BIGINT)")


def try_cast_int(column: str) -> Column:
    """Safely cast a column to INT, returning NULL on invalid input."""
    identifier = _quote_identifier(column)
    return F.expr(f"try_cast({identifier} AS INT)")


def try_cast_double(column: str) -> Column:
    """Safely cast a column to DOUBLE, returning NULL on invalid input."""
    identifier = _quote_identifier(column)
    return F.expr(f"try_cast({identifier} AS DOUBLE)")


def try_parse_timestamp(
    column: str,
    timestamp_format: str = TIMESTAMP_FORMAT,
) -> Column:
    """Safely parse a timestamp using the specified Spark format."""
    identifier = _quote_identifier(column)

    return F.try_to_timestamp(
        F.col(identifier),
        F.lit(timestamp_format),
    )
