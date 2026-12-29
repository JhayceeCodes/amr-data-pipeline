
"""Shared orchestration for loading Gold datasets into PostgreSQL."""

import logging

from pyspark.sql import SparkSession

from amr_pipeline.config import GOLD_DIR
from amr_pipeline.loaders.postgres import load_dataframe_to_postgres
from amr_pipeline.loaders.warehouse import (
    create_staging_table,
    generate_staging_table_name,
    mark_warehouse_load_failed,
    publish_staging_table,
    start_warehouse_load,
    update_warehouse_load_source_rows,
    validate_identifier,
)


logger = logging.getLogger(__name__)


def load_gold_dataset(
    spark: SparkSession,
    table_name: str,
    batch_size: int = 10_000,
) -> str:
    """Load a Gold Parquet dataset into the PostgreSQL warehouse."""

    validate_identifier(table_name)

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    source_path = GOLD_DIR / table_name
    staging_table = generate_staging_table_name(table_name)

    # Start auditing before reading the source.
    load_id = start_warehouse_load(
        target_table=table_name,
        staging_table=staging_table,
        source_path=source_path,
    )

    try:
        # 1. Read Gold dataset.
        df = spark.read.parquet(str(source_path))
        source_rows = df.count()

        if source_rows <= 0:
            raise ValueError(
                f"Cannot load empty Gold dataset: {table_name}"
            )

        update_warehouse_load_source_rows(
            load_id=load_id,
            source_rows=source_rows,
        )

        # 2. Create staging table.
        create_staging_table(
            target_table=table_name,
            staging_table=staging_table,
        )

        # 3. Load staging table.
        load_dataframe_to_postgres(
            df=df,
            table_name=f"staging.{staging_table}",
            batch_size=batch_size,
        )

        # 4. Validate and publish transactionally.
        publish_staging_table(
            target_table=table_name,
            staging_table=staging_table,
            source_path=source_path,
            source_rows=source_rows,
            load_id=load_id,
        )

        logger.info(
            "Gold warehouse load completed | "
            "dataset=%s | load_id=%s | rows=%d",
            table_name,
            load_id,
            source_rows,
        )

        return str(load_id)

    except Exception as exc:
        logger.exception(
            "Gold warehouse load failed | "
            "dataset=%s | load_id=%s",
            table_name,
            load_id,
        )

        try:
            mark_warehouse_load_failed(
                load_id=load_id,
                error=exc,
            )

        except Exception:
            logger.exception(
                "Could not update failed warehouse audit | "
                "load_id=%s",
                load_id,
            )

        raise
