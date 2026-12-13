
"""Silver transformation for antibiotic subtype exposure records."""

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
    "medication_category": "med_category",
    "medication_name": "medication",
    "antibiotic_subtype": "subtype",
    "antibiotic_subtype_category": "subtype_category",
    "medication_time_to_cultureTime": "days_since_prior_medication",
}

REQUIRED_COLUMNS = set(SOURCE_TO_SILVER)

DERIVED_COLUMNS = {
    "pat_enc_csn_id_coded": "_encounter_id",
    "order_proc_id_coded": "_culture_order_id",
    "order_time_jittered_utc": "_culture_time",
    "medication_time_to_cultureTime": (
        "_days_since_prior_medication"
    ),
}


def transform_antibiotic_subtype_exposure(
    source: DataFrame,
) -> tuple[DataFrame, DataFrame, dict]:
    """Transform Bronze antibiotic subtype exposures into Silver.

    Exact full-row duplicates are removed before normalization.
    Exact "Null" placeholders become SQL NULL. Required identifiers and
    culture timestamps are validated. Missing and malformed intervals are
    retained as NULL and reported through data-quality metrics.

    Returns:
        A tuple containing the Silver DataFrame, quarantine DataFrame,
        and transformation metrics.
    """

    missing_columns = REQUIRED_COLUMNS - set(source.columns)

    if missing_columns:
        raise ValueError(
            "Bronze antibiotic subtype exposure is missing required "
            f"columns: {sorted(missing_columns)}"
        )

    # Remove exact duplicate source records across every original column.
    deduplicated, input_rows, duplicate_rows_removed = (
        remove_exact_duplicates(source)
    )

    source_columns = list(deduplicated.columns)

    # Normalize placeholders while preserving original source values.
    normalized, placeholder_counts = normalize_null_placeholders(
        deduplicated,
        preserve_raw=True,
    )

    # Safely parse identifiers, timestamp, and optional interval.
    typed = (
        normalized
        .withColumn(
            DERIVED_COLUMNS["pat_enc_csn_id_coded"],
            try_cast_bigint("pat_enc_csn_id_coded"),
        )
        .withColumn(
            DERIVED_COLUMNS["order_proc_id_coded"],
            try_cast_bigint("order_proc_id_coded"),
        )
        .withColumn(
            DERIVED_COLUMNS["order_time_jittered_utc"],
            try_parse_timestamp("order_time_jittered_utc"),
        )
        .withColumn(
            DERIVED_COLUMNS["medication_time_to_cultureTime"],
            try_cast_int("medication_time_to_cultureTime"),
        )
    )

    # Optional intervals are retained when missing or malformed.
    invalid_interval = (
        F.col("medication_time_to_cultureTime").isNotNull()
        & F.col("_days_since_prior_medication").isNull()
    )

    negative_interval = (
        F.col("_days_since_prior_medication") < 0
    )

    rejection_conditions = {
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
    }

    assessed = typed.withColumn(
        "rejection_reasons",
        build_rejection_reasons(rejection_conditions),
    )

    valid_condition = F.size(F.col("rejection_reasons")) == 0

    quarantine = select_quarantine_rows(
        assessed,
        source_columns,
    )

    # Construct the Silver schema in mapping-defined order.
    silver_columns = [
        F.col(
            DERIVED_COLUMNS.get(source_column, source_column)
        ).alias(silver_column)
        for source_column, silver_column in SOURCE_TO_SILVER.items()
    ]

    silver = assessed.filter(valid_condition).select(*silver_columns)

    # Aggregate row and interval metrics across all deduplicated records.
    metric_row = assessed.agg(
        F.count("*").alias("deduplicated_rows"),
        F.sum(
            F.when(valid_condition, 1).otherwise(0)
        ).alias("output_rows"),
        F.sum(
            F.when(~valid_condition, 1).otherwise(0)
        ).alias("quarantined_rows"),
        F.sum(
            F.when(invalid_interval, 1).otherwise(0)
        ).alias("invalid_intervals"),
        F.sum(
            F.when(negative_interval, 1).otherwise(0)
        ).alias("negative_intervals"),
    ).first()

    output_rows = int(metric_row["output_rows"] or 0)
    quarantined_rows = int(metric_row["quarantined_rows"] or 0)

    metrics = build_row_metrics(
        input_rows=input_rows,
        output_rows=output_rows,
        quarantined_rows=quarantined_rows,
        duplicate_rows_removed=duplicate_rows_removed,
        null_placeholders_converted=placeholder_counts,
        extra_metrics={
            "invalid_intervals": int(
                metric_row["invalid_intervals"] or 0
            ),
            "negative_intervals": int(
                metric_row["negative_intervals"] or 0
            ),
        },
    )

    return silver, quarantine, metrics
