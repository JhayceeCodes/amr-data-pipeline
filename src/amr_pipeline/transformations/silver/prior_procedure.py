
"""Silver transformation for the microbiology prior procedures."""

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from amr_pipeline.transformations.common.casting import (
    try_cast_bigint,
    try_cast_int,
    try_parse_timestamp,
)
from amr_pipeline.transformations.common.deduplication import (
    remove_exact_duplicates,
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
    "order_time_jittered_utc": "culture_time",
    "procedure_description": "procedure_name",
    "procedure_time_to_culturetime": "days_since_prior_procedure",
}

REQUIRED_COLUMNS = {
    "anon_id",
    "pat_enc_csn_id_coded",
    "order_proc_id_coded",
    "order_time_jittered_utc",
    "procedure_description",
}

DERIVED_COLUMNS = {
    "pat_enc_csn_id_coded": "_encounter_id",
    "order_proc_id_coded": "_culture_order_id",
    "order_time_jittered_utc": "_culture_time",
    "procedure_time_to_culturetime": (
        "_days_since_prior_procedure"
    ),
}


def transform_prior_procedures(
    source: DataFrame,
) -> tuple[DataFrame, DataFrame, dict[str, Any]]:
    """Transform prior procedure records into Silver format."""

    missing_required = REQUIRED_COLUMNS - set(source.columns)

    if missing_required:
        raise ValueError(
            "Missing required source columns: "
            f"{sorted(missing_required)}"
        )

    interval_col = "procedure_time_to_culturetime"

    # The interval column must exist, although its values are optional.
    if interval_col not in source.columns:
        raise ValueError(
            "Missing required source columns: "
            f"{sorted({interval_col})}"
        )

    missing_mapped = set(SOURCE_TO_SILVER) - set(source.columns)

    if missing_mapped:
        raise ValueError(
            "Missing mapped source columns: "
            f"{sorted(missing_mapped)}"
        )

    # Remove exact duplicate source records across every original column.
    deduplicated, input_rows, duplicate_rows_removed = (
        remove_exact_duplicates(source)
    )

    source_columns = deduplicated.columns

    # Preserve original values and normalize exact Null placeholders.
    normalized, placeholder_counts = normalize_null_placeholders(
        deduplicated,
        preserve_raw=True,
    )

    # Safely cast identifiers, timestamp, and interval.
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
            "_culture_time",
            try_parse_timestamp("order_time_jittered_utc"),
        )
        .withColumn(
            "_days_since_prior_procedure",
            try_cast_int(interval_col),
        )
    )

    # The interval is optional and does not participate in rejection.
    rejection_reasons = build_rejection_reasons(
        {
            "missing_anon_id": F.col("anon_id").isNull(),
            "invalid_or_missing_encounter_id": (
                F.col("_encounter_id").isNull()
            ),
            "invalid_or_missing_culture_order_id": (
                F.col("_culture_order_id").isNull()
            ),
            "invalid_or_missing_culture_time": (
                F.col("_culture_time").isNull()
            ),
            "missing_procedure_name": (
                F.col("procedure_description").isNull()
            ),
        }
    )

    validated = typed.withColumn(
        "rejection_reasons",
        rejection_reasons,
    )

    valid_condition = F.size("rejection_reasons") == 0

    # Build the Silver dataset.
    silver_columns = [
        (
            F.col(DERIVED_COLUMNS[column])
            if column in DERIVED_COLUMNS
            else F.col(column)
        ).alias(silver_column)
        for column, silver_column in SOURCE_TO_SILVER.items()
    ]

    silver = validated.filter(valid_condition).select(*silver_columns)

    quarantine = select_quarantine_rows(
        validated,
        source_columns,
    )

    # Interval metrics cover all assessed records.
    invalid_interval_condition = (
        F.col(interval_col).isNotNull()
        & F.col("_days_since_prior_procedure").isNull()
    )

    negative_interval_condition = (
        F.col("_days_since_prior_procedure") < 0
    )

    interval_metrics = validated.agg(
        F.sum(
            F.when(invalid_interval_condition, 1).otherwise(0)
        ).alias("invalid_intervals"),
        F.sum(
            F.when(negative_interval_condition, 1).otherwise(0)
        ).alias("negative_intervals"),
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
            "invalid_intervals": int(
                interval_metrics["invalid_intervals"] or 0
            ),
            "negative_intervals": int(
                interval_metrics["negative_intervals"] or 0
            ),
        },
    )

    return silver, quarantine, metrics
