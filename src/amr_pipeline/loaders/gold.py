
"""Shared orchestration for loading Gold datasets into PostgreSQL."""

import logging

from pyspark.sql import SparkSession

from amr_pipeline.config import GOLD_DIR
from amr_pipeline.loaders.postgres import load_dataframe_to_postgres
from amr_pipeline.loaders.warehouse import (
    create_staging_table,
    generate_staging_table_name,
    publish_staging_table,
)

logger = logging.getLogger(__name__)


def load_gold_dataset(
    spark: SparkSession,
    table_name: str,
    batch_size: int = 10_000,
) -> str:
    """Load a Gold Parquet dataset into the PostgreSQL warehouse."""

    source_path = GOLD_DIR / table_name

    logger.info(
        "Starting Gold warehouse load | dataset=%s | source=%s",
        table_name,
        source_path,
    )

    # 1. Read Gold dataset.
    df = spark.read.parquet(str(source_path))

    source_rows = df.count()

    logger.info(
        "Gold dataset loaded | dataset=%s | rows=%d",
        table_name,
        source_rows,
    )

    if source_rows == 0:
        raise ValueError(
            f"Cannot load empty Gold dataset: {table_name}"
        )

    # 2. Generate and create a unique staging table.
    staging_table = generate_staging_table_name(table_name)

    create_staging_table(
        target_table=table_name,
        staging_table=staging_table,
    )

    logger.info(
        "Staging table prepared | table=staging.%s",
        staging_table,
    )

    # 3. Write the DataFrame into PostgreSQL staging.
    load_dataframe_to_postgres(
        df=df,
        table_name=f"staging.{staging_table}",
        batch_size=batch_size,
    )

    logger.info(
        "Gold dataset staged successfully | "
        "table=staging.%s | rows=%d",
        staging_table,
        source_rows,
    )

    # 4. Validate and transactionally publish.
    load_id = publish_staging_table(
        target_table=table_name,
        staging_table=staging_table,
        source_path=source_path,
        source_rows=source_rows,
    )

    logger.info(
        "Gold warehouse load completed | "
        "dataset=%s | load_id=%s | rows=%d",
        table_name,
        load_id,
        source_rows,
    )

    return load_id
