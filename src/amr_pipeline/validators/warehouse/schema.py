"""Expected Gold schemas and PostgreSQL structural validation."""

from dataclasses import dataclass
from typing import Any

import psycopg


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    postgres_type: str


@dataclass(frozen=True)
class DatasetSpec:
    table_name: str
    columns: tuple[ColumnSpec, ...]


DATASETS: tuple[DatasetSpec, ...] = (
    DatasetSpec(
        table_name="gold_antibiotic_exposure_resistance",
        columns=(
            ColumnSpec("anon_id", "text"),
            ColumnSpec("encounter_id", "bigint"),
            ColumnSpec("culture_order_id", "bigint"),
            ColumnSpec("prior_medication", "text"),
            ColumnSpec("prior_antibiotic_class", "text"),
            ColumnSpec("prior_antibiotic_subtype", "text"),
            ColumnSpec("days_since_prior_medication", "integer"),
            ColumnSpec("exposure_timing", "text"),
            ColumnSpec("organism", "text"),
            ColumnSpec("antibiotic", "text"),
            ColumnSpec("susceptibility", "text"),
        ),
    ),
    DatasetSpec(
        table_name="gold_resistance_history",
        columns=(
            ColumnSpec("anon_id", "text"),
            ColumnSpec("encounter_id", "bigint"),
            ColumnSpec("culture_order_id", "bigint"),
            ColumnSpec("culture_time", "timestamp without time zone"),
            ColumnSpec("antibiotic", "text"),
            ColumnSpec("resistance_to_culture_days", "integer"),
            ColumnSpec("organism", "text"),
            ColumnSpec("resistance_interval_year_bucket", "text"),
        ),
    ),
    DatasetSpec(
        table_name="gold_antibiotic_susceptibility_trends",
        columns=(
            ColumnSpec("anon_id", "text"),
            ColumnSpec("encounter_id", "bigint"),
            ColumnSpec("culture_order_id", "bigint"),
            ColumnSpec("culture_time", "timestamp without time zone"),
            ColumnSpec("care_setting", "text"),
            ColumnSpec("culture_type", "text"),
            ColumnSpec("was_positive", "boolean"),
            ColumnSpec("organism", "text"),
            ColumnSpec("antibiotic", "text"),
            ColumnSpec("susceptibility", "text"),
            ColumnSpec("culture_year", "integer"),
            ColumnSpec("culture_month", "integer"),
            ColumnSpec("culture_year_month", "text"),
        ),
    ),
    DatasetSpec(
        table_name="gold_prior_infection_resistance",
        columns=(
            ColumnSpec("anon_id", "text"),
            ColumnSpec("encounter_id", "bigint"),
            ColumnSpec("culture_order_id", "bigint"),
            ColumnSpec("prior_organism", "text"),
            ColumnSpec("days_since_prior_infection", "integer"),
            ColumnSpec("organism", "text"),
            ColumnSpec("antibiotic", "text"),
            ColumnSpec("susceptibility", "text"),
            ColumnSpec("culture_type", "text"),
            ColumnSpec("care_setting", "text"),
        ),
    ),
    DatasetSpec(
        table_name="gold_procedure_susceptibility",
        columns=(
            ColumnSpec("anon_id", "text"),
            ColumnSpec("encounter_id", "bigint"),
            ColumnSpec("culture_order_id", "bigint"),
            ColumnSpec("procedure_name", "text"),
            ColumnSpec("days_since_prior_procedure", "integer"),
            ColumnSpec("organism", "text"),
            ColumnSpec("antibiotic", "text"),
            ColumnSpec("susceptibility", "text"),
            ColumnSpec("culture_type", "text"),
            ColumnSpec("care_setting", "text"),
        ),
    ),
)


def validate_table_schema(
    connection: psycopg.Connection,
    dataset: DatasetSpec,
    schema_name: str = "public",
) -> dict[str, Any]:
    """Compare a PostgreSQL table with its expected Gold schema."""

    query = """
        SELECT
            column_name,
            data_type,
            ordinal_position,
            is_nullable
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
        ORDER BY ordinal_position
    """

    with connection.cursor() as cursor:
        cursor.execute(
            query,
            (schema_name, dataset.table_name),
        )
        actual_columns = cursor.fetchall()

    if not actual_columns:
        return {
            "check_name": "schema_validation",
            "dataset": dataset.table_name,
            "status": "failed",
            "message": "Table does not exist or has no visible columns.",
            "expected_columns": len(dataset.columns),
            "actual_columns": 0,
            "issues": ["Table not found."],
        }

    expected_names = [
        column.name for column in dataset.columns
    ]
    actual_names = [
        row[0] for row in actual_columns
    ]

    issues: list[str] = []

    if expected_names != actual_names:
        issues.append("Column names or column order do not match.")

    actual_by_name = {
        row[0]: {
            "data_type": row[1],
            "ordinal_position": row[2],
            "is_nullable": row[3],
        }
        for row in actual_columns
    }

    for expected in dataset.columns:
        actual = actual_by_name.get(expected.name)

        if actual is None:
            continue

        if actual["data_type"] != expected.postgres_type:
            issues.append(
                f"{expected.name}: expected "
                f"{expected.postgres_type}, found "
                f"{actual['data_type']}."
            )

    return {
        "check_name": "schema_validation",
        "dataset": dataset.table_name,
        "status": "passed" if not issues else "failed",
        "message": (
            "Schema matches the expected Gold schema."
            if not issues
            else "Schema validation detected differences."
        ),
        "expected_columns": len(dataset.columns),
        "actual_columns": len(actual_columns),
        "issues": issues,
    }


def validate_all_schemas(
    connection: psycopg.Connection,
    schema_name: str = "public",
) -> list[dict[str, Any]]:
    """Validate the schemas of all registered Gold datasets."""

    return [
        validate_table_schema(
            connection,
            dataset,
            schema_name,
        )
        for dataset in DATASETS
    ]