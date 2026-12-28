
"""Load Spark DataFrames into PostgreSQL."""

import re

from pyspark.sql import DataFrame

from amr_pipeline.postgres import get_postgres_config


IDENTIFIER_PATTERN = re.compile(r"[a-z][a-z0-9_]*")


def validate_table_name(table_name: str) -> None:
    """Validate a PostgreSQL table name, optionally schema-qualified."""

    parts = table_name.split(".")

    if (
        len(parts) not in {1, 2}
        or not all(IDENTIFIER_PATTERN.fullmatch(part) for part in parts)
    ):
        raise ValueError(
            f"Invalid PostgreSQL table name: {table_name}"
        )


def load_dataframe_to_postgres(
    df: DataFrame,
    table_name: str,
    batch_size: int = 10_000,
) -> None:
    """Append a Spark DataFrame to a PostgreSQL table."""

    validate_table_name(table_name)

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    if df.isEmpty():
        raise ValueError(
            f"Cannot load an empty DataFrame into {table_name}."
        )

    jdbc_url, properties = get_postgres_config()

    (
        df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table_name)
        .options(**properties)
        .option("batchsize", str(batch_size))
        .mode("append")
        .save()
    )
