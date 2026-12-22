"""Completeness validation between Gold Parquet and PostgreSQL."""

from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from amr_pipeline.validators.warehouse.schema import DatasetSpec


def profile_parquet_dataset(
    spark: SparkSession,
    source_path: Path,
    dataset: DatasetSpec,
) -> dict[str, Any]:
    """Calculate row and column null counts from a Gold Parquet dataset."""

    if not source_path.exists():
        raise FileNotFoundError(
            f"Gold dataset not found: {source_path}"
        )

    df = spark.read.parquet(str(source_path))

    expected_columns = [
        column.name for column in dataset.columns
    ]

    if df.columns != expected_columns:
        raise ValueError(
            f"Parquet schema mismatch for {dataset.table_name}. "
            f"Expected columns: {expected_columns}; "
            f"found: {df.columns}"
        )

    aggregations = [
        F.count(F.lit(1)).alias("__total_rows")
    ]

    aggregations.extend(
        F.count(
            F.when(F.col(column.name).isNull(), F.lit(1))
        ).alias(column.name)
        for column in dataset.columns
    )

    result = df.agg(*aggregations).first().asDict()

    return {
        "row_count": int(result["__total_rows"]),
        "null_counts": {
            column.name: int(result[column.name] or 0)
            for column in dataset.columns
        },
    }


def profile_postgres_dataset(
    connection: psycopg.Connection,
    dataset: DatasetSpec,
    schema_name: str = "public",
) -> dict[str, Any]:
    """Calculate row and column null counts from PostgreSQL."""

    expressions = [
        sql.SQL("COUNT(*) AS {}").format(
            sql.Identifier("__total_rows")
        )
    ]

    expressions.extend(
        sql.SQL(
            "COUNT(*) FILTER (WHERE {} IS NULL) AS {}"
        ).format(
            sql.Identifier(column.name),
            sql.Identifier(column.name),
        )
        for column in dataset.columns
    )

    query = sql.SQL("SELECT {} FROM {}.{}").format(
        sql.SQL(", ").join(expressions),
        sql.Identifier(schema_name),
        sql.Identifier(dataset.table_name),
    )

    with connection.cursor() as cursor:
        cursor.execute(query)
        result = cursor.fetchone()

    return {
        "row_count": int(result[0]),
        "null_counts": {
            column.name: int(result[index + 1])
            for index, column in enumerate(dataset.columns)
        },
    }


def validate_completeness(
    parquet_profile: dict[str, Any],
    postgres_profile: dict[str, Any],
    dataset: DatasetSpec,
) -> dict[str, Any]:
    """Compare Parquet and PostgreSQL row and null counts."""

    issues: list[dict[str, Any]] = []

    parquet_rows = parquet_profile["row_count"]
    postgres_rows = postgres_profile["row_count"]

    row_count_passed = parquet_rows == postgres_rows

    if not row_count_passed:
        issues.append({
            "check": "row_count",
            "expected": parquet_rows,
            "actual": postgres_rows,
        })

    null_count_results = {}

    for column in dataset.columns:
        parquet_nulls = parquet_profile["null_counts"][column.name]
        postgres_nulls = postgres_profile["null_counts"][column.name]

        passed = parquet_nulls == postgres_nulls

        null_count_results[column.name] = {
            "parquet_nulls": parquet_nulls,
            "postgres_nulls": postgres_nulls,
            "status": "passed" if passed else "failed",
        }

        if not passed:
            issues.append({
                "check": "null_count",
                "column": column.name,
                "expected": parquet_nulls,
                "actual": postgres_nulls,
            })

    return {
        "check_name": "completeness_validation",
        "dataset": dataset.table_name,
        "status": "passed" if not issues else "failed",
        "row_count": {
            "parquet": parquet_rows,
            "postgres": postgres_rows,
            "status": "passed" if row_count_passed else "failed",
        },
        "null_counts": null_count_results,
        "issues": issues,
    }


def validate_dataset_completeness(
    spark: SparkSession,
    connection: psycopg.Connection,
    gold_dir: Path,
    dataset: DatasetSpec,
    schema_name: str = "public",
) -> dict[str, Any]:
    """Profile and compare one Gold dataset across both storage layers."""

    source_path = gold_dir / dataset.table_name

    parquet_profile = profile_parquet_dataset(
        spark,
        source_path,
        dataset,
    )

    postgres_profile = profile_postgres_dataset(
        connection,
        dataset,
        schema_name,
    )

    return validate_completeness(
        parquet_profile,
        postgres_profile,
        dataset,
    )