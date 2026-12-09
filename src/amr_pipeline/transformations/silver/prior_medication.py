
"""Silver transformation for prior medication records."""

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from amr_pipeline.transformations.common.casting import (
    try_cast_bigint,
    try_cast_double,
)
from amr_pipeline.transformations.common.metrics import build_row_metrics
from amr_pipeline.transformations.common.normalization import (
    normalize_null_placeholders,
)
from amr_pipeline.transformations.common.quarantine import (
    build_rejection_reasons,
    select_quarantine_rows,
)


SOURCE_TO_SILVER = {
    "anon_id": "anon_id",
    "pat_enc_csn_id_coded": "encounter_id",
    "order_proc_id_coded": "culture_order_id",
    "medication_name": "medication",
    "medication_time_to_culturetime": "days_since_prior_medication",
    "medication_category": "med_category",
}

REQUIRED_COLUMNS = {
    "anon_id",
    "pat_enc_csn_id_coded",
    "order_proc_id_coded",
}

DERIVED_COLUMNS = {
    "pat_enc_csn_id_coded": "_encounter_id",
    "order_proc_id_coded": "_culture_order_id",
    "medication_time_to_culturetime": "_days_since_prior_medication",
}


def transform_prior_medication(
    source: DataFrame,
) -> tuple[DataFrame, DataFrame, dict[str, Any]]:
    """Transform Bronze prior medication records into Silver format."""
    missing_required = REQUIRED_COLUMNS - set(source.columns)

    if missing_required:
        raise ValueError(
            "Bronze prior medication is missing required columns: "
            f"{sorted(missing_required)}"
        )

    missing_mapped = set(SOURCE_TO_SILVER) - set(source.columns)

    if missing_mapped:
        raise ValueError(
            "Bronze prior medication is missing mapped columns: "
            f"{sorted(missing_mapped)}"
        )

    input_rows = source.count()

    # Remove exact duplicate source records.
    # Every original source column participates in deduplication.
    deduplicated = source.dropDuplicates(source.columns)

    deduplicated_rows = deduplicated.count()
    duplicate_rows_removed = input_rows - deduplicated_rows

    source_columns = deduplicated.columns

    # Preserve original values and normalize after deduplication.
    normalized, placeholder_counts = normalize_null_placeholders(
        deduplicated,
        preserve_raw=True,
    )

    typed = (
        normalized
        .withColumn(
            "_encounter_id",
            try_cast_bigint("pat_enc_csn_id_coded"),
        )
        .withColumn(
            "_culture_order_id",
            try_cast_bigint("order_proc_id_coded"),
        )
        .withColumn(
            "_days_since_prior_medication",
            try_cast_double("medication_time_to_culturetime"),
        )
    )

    # The interval is optional. Malformed values are tracked, not rejected.
    invalid_interval_condition = (
        F.col("medication_time_to_culturetime").isNotNull()
        & F.col("_days_since_prior_medication").isNull()
    )

    negative_interval_condition = (
        F.col("_days_since_prior_medication") < 0
    )

    rejection_reasons = build_rejection_reasons(
        {
            "missing_anon_id": F.col("anon_id").isNull(),
            "invalid_or_missing_encounter_id": (
                F.col("_encounter_id").isNull()
            ),
            "invalid_or_missing_culture_order_id": (
                F.col("_culture_order_id").isNull()
            ),
        }
    )

    assessed = typed.withColumn(
        "rejection_reasons",
        rejection_reasons,
    )

    valid_condition = F.size("rejection_reasons") == 0

    silver_columns = []

    for source_column, silver_column in SOURCE_TO_SILVER.items():
        working_column = DERIVED_COLUMNS.get(
            source_column,
            source_column,
        )

        expression = F.col(working_column)

        if source_column == "anon_id":
            expression = expression.cast("string")

        silver_columns.append(expression.alias(silver_column))

    silver = assessed.filter(valid_condition).select(*silver_columns)

    quarantine = select_quarantine_rows(
        assessed,
        source_columns,
    )

    interval_metrics = assessed.agg(
        F.sum(
            F.when(invalid_interval_condition, 1).otherwise(0)
        ).alias("invalid_medication_intervals"),
        F.sum(
            F.when(negative_interval_condition, 1).otherwise(0)
        ).alias("negative_medication_intervals"),
    ).first()

    output_rows = silver.count()
    quarantined_rows = quarantine.count()

    metrics = build_row_metrics(
        input_rows=input_rows,
        output_rows=output_rows,
        quarantined_rows=quarantined_rows,
        duplicate_rows_removed=duplicate_rows_removed,
        null_placeholders_converted=placeholder_counts,
        extra_metrics={
            "invalid_medication_intervals": int(
                interval_metrics["invalid_medication_intervals"] or 0
            ),
            "negative_medication_intervals": int(
                interval_metrics["negative_medication_intervals"] or 0
            ),
        },
    )

    return silver, quarantine, metrics
