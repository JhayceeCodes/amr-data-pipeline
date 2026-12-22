
"""Dataset-specific warehouse data integrity checks."""

from typing import Any

import psycopg
from psycopg import sql

from amr_pipeline.validators.warehouse.schema import DatasetSpec


def _required_value_checks(
    dataset: DatasetSpec,
    columns: tuple[str, ...],
) -> list[tuple[str, sql.Composable]]:
    """Build non-null checks for required dataset fields."""

    available = {column.name for column in dataset.columns}
    checks = []

    for name in columns:
        if name not in available:
            raise ValueError(
                f"{dataset.table_name} does not define "
                f"required column {name!r}."
            )

        checks.append((
            f"required_{name}",
            sql.Identifier(name) + sql.SQL(" IS NULL"),
        ))

    return checks


def _dataset_checks(
    dataset: DatasetSpec,
) -> list[tuple[str, sql.Composable]]:
    """Return documented business-rule violation predicates."""

    table = dataset.table_name

    # ---------------------------------------------------------
    # 1. Antibiotic exposure and resistance
    # ---------------------------------------------------------

    if table == "gold_antibiotic_exposure_resistance":
        checks = _required_value_checks(
            dataset,
            (
                "anon_id",
                "encounter_id",
                "culture_order_id",
                "prior_medication",
                "organism",
                "antibiotic",
                "susceptibility",
            ),
        )

        days = sql.Identifier("days_since_prior_medication")
        timing = sql.Identifier("exposure_timing")

        expected_timing = (
            sql.SQL("CASE ")
            + sql.SQL(
                "WHEN {days} IS NULL "
                "THEN 'unknown_interval' "
            ).format(days=days)
            + sql.SQL(
                "WHEN {days} < 0 "
                "THEN 'negative_interval' "
            ).format(days=days)
            + sql.SQL(
                "WHEN {days} = 0 "
                "THEN 'zero_day_interval' "
            ).format(days=days)
            + sql.SQL(
                "ELSE 'prior_day_exposure' END"
            )
        )

        checks.append((
            "exposure_timing_matches_interval",
            timing
            + sql.SQL(" IS DISTINCT FROM (")
            + expected_timing
            + sql.SQL(")"),
        ))

        return checks

    # ---------------------------------------------------------
    # 2. Historical resistance
    # ---------------------------------------------------------

    if table == "gold_resistance_history":
        checks = _required_value_checks(
            dataset,
            (
                "anon_id",
                "encounter_id",
                "culture_order_id",
                "antibiotic",
                "organism",
                "resistance_interval_year_bucket",
            ),
        )

        days = sql.Identifier("resistance_to_culture_days")
        bucket = sql.Identifier(
            "resistance_interval_year_bucket"
        )

        expected_bucket = (
            sql.SQL("CASE ")
            + sql.SQL(
                "WHEN {days} IS NULL "
                "THEN 'missing' "
            ).format(days=days)
            + sql.SQL(
                "WHEN {days} < 0 "
                "THEN 'invalid_negative_interval' "
            ).format(days=days)
            + sql.SQL(
                "WHEN {days} <= 365 "
                "THEN 'less_than_1_year' "
            ).format(days=days)
            + sql.SQL(
                "WHEN {days} <= 1095 "
                "THEN '1_to_3_years' "
            ).format(days=days)
            + sql.SQL(
                "WHEN {days} <= 1826 "
                "THEN '3_to_5_years' "
            ).format(days=days)
            + sql.SQL(
                "WHEN {days} <= 3652 "
                "THEN '5_to_10_years' "
            ).format(days=days)
            + sql.SQL(
                "ELSE '10_plus_years' END"
            )
        )

        checks.append((
            "resistance_interval_bucket_matches_days",
            bucket
            + sql.SQL(" IS DISTINCT FROM (")
            + expected_bucket
            + sql.SQL(")"),
        ))

        return checks

    # ---------------------------------------------------------
    # 3. Antibiotic susceptibility trends
    # ---------------------------------------------------------

    if table == "gold_antibiotic_susceptibility_trends":
        checks = _required_value_checks(
            dataset,
            (
                "anon_id",
                "encounter_id",
                "culture_order_id",
                "was_positive",
                "organism",
                "antibiotic",
                "susceptibility",
            ),
        )

        checks.append((
            "culture_must_be_positive",
            sql.Identifier("was_positive")
            + sql.SQL(" IS DISTINCT FROM TRUE"),
        ))

        culture_time = sql.Identifier("culture_time")
        year = sql.Identifier("culture_year")
        month = sql.Identifier("culture_month")
        year_month = sql.Identifier("culture_year_month")

        checks.append((
            "temporal_fields_null_when_culture_time_missing",
            culture_time
            + sql.SQL(" IS NULL AND (")
            + year + sql.SQL(" IS NOT NULL OR ")
            + month + sql.SQL(" IS NOT NULL OR ")
            + year_month + sql.SQL(" IS NOT NULL)"),
        ))

        checks.append((
            "temporal_fields_match_culture_time",
            culture_time
            + sql.SQL(" IS NOT NULL AND (")
            + year
            + sql.SQL(" IS DISTINCT FROM EXTRACT(YEAR FROM ")
            + culture_time
            + sql.SQL(")::integer OR ")
            + month
            + sql.SQL(" IS DISTINCT FROM EXTRACT(MONTH FROM ")
            + culture_time
            + sql.SQL(")::integer OR ")
            + year_month
            + sql.SQL(" IS DISTINCT FROM TO_CHAR(")
            + culture_time
            + sql.SQL(", 'YYYY-MM'))"),
        ))

        return checks

    # ---------------------------------------------------------
    # 4. Prior infection and resistance
    # ---------------------------------------------------------

    if table == "gold_prior_infection_resistance":
        return _required_value_checks(
            dataset,
            (
                "anon_id",
                "encounter_id",
                "culture_order_id",
                "prior_organism",
                "organism",
                "antibiotic",
                "susceptibility",
            ),
        )

    # ---------------------------------------------------------
    # 5. Procedure and susceptibility
    # ---------------------------------------------------------

    if table == "gold_procedure_susceptibility":
        return _required_value_checks(
            dataset,
            (
                "anon_id",
                "encounter_id",
                "culture_order_id",
                "procedure_name",
                "organism",
                "antibiotic",
                "susceptibility",
            ),
        )

    raise ValueError(
        f"No integrity rules are registered for "
        f"{dataset.table_name!r}."
    )


def validate_dataset_integrity(
    connection: psycopg.Connection,
    dataset: DatasetSpec,
    schema_name: str = "public",
) -> dict[str, Any]:
    """Run dataset-specific integrity checks in PostgreSQL."""

    checks = _dataset_checks(dataset)

    expressions = [
        sql.SQL(
            "COUNT(*) FILTER (WHERE {}) AS {}"
        ).format(
            predicate,
            sql.Identifier(check_name),
        )
        for check_name, predicate in checks
    ]

    query = sql.SQL("SELECT {} FROM {}.{}").format(
        sql.SQL(", ").join(expressions),
        sql.Identifier(schema_name),
        sql.Identifier(dataset.table_name),
    )

    with connection.cursor() as cursor:
        cursor.execute(query)
        counts = cursor.fetchone()

    check_results = []
    issues = []

    for index, (check_name, _) in enumerate(checks):
        violations = int(counts[index] or 0)
        passed = violations == 0

        result = {
            "check": check_name,
            "status": "passed" if passed else "failed",
            "violation_rows": violations,
        }

        check_results.append(result)

        if not passed:
            issues.append(result.copy())

    return {
        "check_name": "integrity_validation",
        "dataset": dataset.table_name,
        "status": "passed" if not issues else "failed",
        "checks": check_results,
        "issues": issues,
    }
