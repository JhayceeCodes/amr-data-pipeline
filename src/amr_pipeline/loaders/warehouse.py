
"""PostgreSQL warehouse loading utilities."""

import logging
import re
import uuid

from pathlib import Path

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


def drop_staging_table(staging_table: str) -> None:
    """Drop a staging table after successful publication."""

    validate_identifier(staging_table)

    query = sql.SQL(
        "DROP TABLE IF EXISTS {}"
    ).format(
        sql.Identifier(STAGING_SCHEMA, staging_table)
    )

    with get_postgres_connection() as conn:
        conn.execute(query)

    logger.info(
        "Staging table cleanup completed | schema=%s | table=%s",
        STAGING_SCHEMA,
        staging_table,
    )


def start_warehouse_load(
    target_table: str,
    staging_table: str,
    source_path: str | Path,
) -> uuid.UUID:
    """Create an audit record before starting a warehouse load."""

    validate_identifier(target_table)
    validate_identifier(staging_table)

    load_id = uuid.uuid4()

    with get_postgres_connection() as conn:
        conn.execute(
            """
            INSERT INTO ops.warehouse_load_audit (
                load_id,
                target_schema,
                target_table,
                staging_schema,
                staging_table,
                source_path,
                status
            )
            VALUES (%s, %s, %s, %s, %s, %s, 'started')
            """,
            (
                load_id,
                WAREHOUSE_SCHEMA,
                target_table,
                STAGING_SCHEMA,
                staging_table,
                str(source_path),
            ),
        )

    logger.info(
        "Warehouse load audit started | "
        "load_id=%s | target=%s.%s",
        load_id,
        WAREHOUSE_SCHEMA,
        target_table,
    )

    return load_id


def update_warehouse_load_source_rows(
    load_id: uuid.UUID,
    source_rows: int,
) -> None:
    """Update the source row count in the load audit."""

    with get_postgres_connection() as conn:
        result = conn.execute(
            """
            UPDATE ops.warehouse_load_audit
            SET source_rows = %s
            WHERE load_id = %s
              AND status = 'started'
            """,
            (source_rows, load_id),
        )

        if result.rowcount != 1:
            raise RuntimeError(
                f"Could not update source row count for load {load_id}."
            )


def mark_warehouse_load_failed(
    load_id: uuid.UUID,
    error: Exception,
) -> None:
    """Mark a warehouse load as failed."""

    with get_postgres_connection() as conn:
        result = conn.execute(
            """
            UPDATE ops.warehouse_load_audit
            SET
                status = 'failed',
                completed_at = NOW(),
                error_message = %s
            WHERE load_id = %s
              AND status = 'started'
            """,
            (str(error)[:4000], load_id),
        )

        if result.rowcount != 1:
            raise RuntimeError(
                f"Could not mark warehouse load {load_id} as failed."
            )

    logger.error(
        "Warehouse load marked as failed | load_id=%s",
        load_id,
    )


def publish_staging_table(
    target_table: str,
    staging_table: str,
    source_path: str | Path,
    source_rows: int,
    load_id: uuid.UUID,
) -> str:
    """Transactionally replace a warehouse table using staged data."""

    validate_identifier(target_table)
    validate_identifier(staging_table)

    if source_rows <= 0:
        raise ValueError(
            "Cannot publish an empty dataset. "
            "The warehouse table will remain unchanged."
        )

    target_schema = WAREHOUSE_SCHEMA
    staging_schema = STAGING_SCHEMA

    target_ref = sql.Identifier(target_schema, target_table)
    staging_ref = sql.Identifier(staging_schema, staging_table)

    logger.info(
        "Starting warehouse publication | load_id=%s | "
        "target=%s.%s | staging=%s.%s",
        load_id,
        target_schema,
        target_table,
        staging_schema,
        staging_table,
    )

    try:
        with get_postgres_connection() as conn:

            # Serialize publications targeting the same warehouse table.
            lock_key = f"{target_schema}.{target_table}"

            conn.execute(
                """
                SELECT pg_advisory_xact_lock(
                    hashtextextended(%s, 0)
                )
                """,
                (lock_key,),
            )

            def get_column_metadata(
                schema_name: str,
                table_name: str,
            ) -> list[tuple]:
                """Retrieve ordered PostgreSQL column metadata."""

                return conn.execute(
                    """
                    SELECT
                        column_name,
                        data_type,
                        udt_name,
                        character_maximum_length,
                        numeric_precision,
                        numeric_scale,
                        datetime_precision,
                        is_nullable
                    FROM information_schema.columns
                    WHERE table_schema = %s
                      AND table_name = %s
                    ORDER BY ordinal_position
                    """,
                    (schema_name, table_name),
                ).fetchall()

            # Retrieve target and staging schemas.
            target_columns = get_column_metadata(
                target_schema,
                target_table,
            )

            staging_columns = get_column_metadata(
                staging_schema,
                staging_table,
            )

            if not target_columns:
                raise ValueError(
                    f"Target table does not exist: "
                    f"{target_schema}.{target_table}"
                )

            if not staging_columns:
                raise ValueError(
                    f"Staging table does not exist: "
                    f"{staging_schema}.{staging_table}"
                )

            # Validate schema compatibility.
            if target_columns != staging_columns:
                raise ValueError(
                    "Target and staging table schemas do not match.\n"
                    f"Target schema: {target_columns}\n"
                    f"Staging schema: {staging_columns}"
                )

            # Extract column names and construct the INSERT column list.
            target_column_names = [
                column[0] for column in target_columns
            ]

            column_list = sql.SQL(", ").join(
                sql.Identifier(column)
                for column in target_column_names
            )

            # Validate staging row count against the Spark source count.
            staged_rows = conn.execute(
                sql.SQL("SELECT COUNT(*) FROM {}").format(
                    staging_ref
                )
            ).fetchone()[0]

            if staged_rows != source_rows:
                raise ValueError(
                    f"Staging row count mismatch: "
                    f"source={source_rows}, staged={staged_rows}"
                )

            # Replace warehouse data inside the current transaction.
            conn.execute(
                sql.SQL("TRUNCATE TABLE {}").format(target_ref)
            )

            conn.execute(
                sql.SQL(
                    """
                    INSERT INTO {} ({})
                    SELECT {}
                    FROM {}
                    """
                ).format(
                    target_ref,
                    column_list,
                    column_list,
                    staging_ref,
                )
            )

            # Validate the published row count.
            target_rows = conn.execute(
                sql.SQL("SELECT COUNT(*) FROM {}").format(
                    target_ref
                )
            ).fetchone()[0]

            if target_rows != staged_rows:
                raise ValueError(
                    f"Published row count mismatch: "
                    f"staged={staged_rows}, target={target_rows}"
                )

            # Audit success commits atomically with warehouse replacement.
            audit_result = conn.execute(
                """
                UPDATE ops.warehouse_load_audit
                SET
                    source_rows = %s,
                    staged_rows = %s,
                    target_rows = %s,
                    status = 'success',
                    completed_at = NOW()
                WHERE load_id = %s
                  AND status = 'started'
                """,
                (source_rows, staged_rows, target_rows, load_id),
            )

            if audit_result.rowcount != 1:
                raise RuntimeError(
                    f"Expected to update one audit record for "
                    f"{load_id}, but updated {audit_result.rowcount}."
                )

    except Exception:
        # The publication transaction rolls back automatically.
        # The shared loader is responsible for recording failure.
        logger.exception(
            "Warehouse publication failed | load_id=%s | "
            "target=%s.%s",
            load_id,
            target_schema,
            target_table,
        )
        raise

    # Publication has committed successfully.
    # Cleanup is independent of the publishing transaction.
    try:
        drop_staging_table(staging_table)

    except Exception:
        logger.exception(
            "Warehouse publication succeeded, but staging cleanup failed | "
            "load_id=%s | staging=%s.%s",
            load_id,
            STAGING_SCHEMA,
            staging_table,
        )

    logger.info(
        "Warehouse publication completed | load_id=%s | "
        "target=%s.%s | rows=%d",
        load_id,
        target_schema,
        target_table,
        target_rows,
    )

    return str(load_id)
