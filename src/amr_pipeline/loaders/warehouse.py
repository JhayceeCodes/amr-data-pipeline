
"""PostgreSQL warehouse loading utilities."""

import logging
import re
import uuid

from psycopg import sql

from amr_pipeline.postgres import get_postgres_connection


logger = logging.getLogger(__name__)

WAREHOUSE_SCHEMA = "warehouse"
STAGING_SCHEMA = "staging"
OPS_SCHEMA = "ops"

IDENTIFIER_PATTERN = re.compile(r"[a-z][a-z0-9_]*")


def validate_identifier(value: str) -> None:
    """Validate a PostgreSQL identifier."""

    if not IDENTIFIER_PATTERN.fullmatch(value):
        raise ValueError(
            f"Invalid PostgreSQL identifier: {value}"
        )


def generate_staging_table_name(
    target_table: str,
) -> str:
    """Generate a unique staging table name."""

    validate_identifier(target_table)

    run_suffix = uuid.uuid4().hex[:12]

    staging_table = f"stg_{target_table}_{run_suffix}"

    validate_identifier(staging_table)

    return staging_table


def create_staging_table(
    target_table: str,
    staging_table: str,
) -> None:
    """Create an empty staging table matching the warehouse table."""

    validate_identifier(target_table)
    validate_identifier(staging_table)

    query = sql.SQL(
        """
        CREATE TABLE {} (
            LIKE {} INCLUDING DEFAULTS
        )
        """
    ).format(
        sql.Identifier(STAGING_SCHEMA, staging_table),
        sql.Identifier(WAREHOUSE_SCHEMA, target_table),
    )

    with get_postgres_connection() as conn:
        conn.execute(query)

    logger.info(
        "Created staging table | "
        "schema=%s | table=%s | target=%s.%s",
        STAGING_SCHEMA,
        staging_table,
        WAREHOUSE_SCHEMA,
        target_table,
    )
