"""Load Spark DataFrames into PostgreSQL."""

import re

from pyspark.sql import DataFrame

from amr_pipeline.postgres import get_postgres_config


def load_dataframe_to_postgres(
    df: DataFrame,
    table_name: str,
    batch_size: int = 10_000,
) -> None:
    """Append a Spark DataFrame to PostgreSQL."""

    if not re.fullmatch(r"[a-z][a-z0-9_]*", table_name):
        raise ValueError(f"Invalid PostgreSQL table name: {table_name}")

    if df.isEmpty():
        raise ValueError(f"Cannot load an empty DataFrame into {table_name}.")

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