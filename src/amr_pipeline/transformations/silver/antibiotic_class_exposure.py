
"""Silver transformation for antibiotic class exposure records."""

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
    "antibiotic_class": "antibiotic_class",
    "time_to_culturetime": "days_before_culture",
}

REQUIRED_COLUMNS = set(SOURCE_TO_SILVER)

DERIVED_COLUMNS = {
    "pat_enc_csn_id_coded": "_encounter_id",
    "order_proc_id_coded": "_culture_order_id",
    "order_time_jittered_utc": "_culture_time",
    "time_to_culturetime": "_days_before_culture",
}


def transform_antibiotic_class_exposure(
    source: DataFrame,
) -> tuple[DataFrame, DataFrame, dict]:
    """Transform antibiotic class exposure records into Silver.

    Exact full-row duplicates are removed before normalization.
    Exact "Null" placeholders become SQL NULL. Required identifier and
    timestamp failures are quarantined. Optional missing values and invalid
    intervals are retained, with invalid intervals represented as NULL.
    """

    missing_columns = REQUIRED_COLUMNS - set(source.columns)

    if missing_columns:
        raise ValueError(
            "Missing required source columns: "
            f"{sorted(missing_columns)}"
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

    # Build parsed fields without modifying the retained raw values.
    parsed = (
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
            DERIVED_COLUMNS["time_to_culturetime"],
            try_cast_int("time_to_culturetime"),
        )
    )

    # Required-field validation. Optional exposure fields are not required
    # for a record to remain in Silver.
    rejection_conditions = {
        "missing_anon_id": F.col("anon_id").isNull(),
        "invalid_encounter_id": F.col("_encounter_id").isNull(),
        "invalid_culture_order_id": (
            F.col("_culture_order_id").isNull()
        ),
        "invalid_culture_time": F.col("_culture_time").isNull(),
    }

    classified = parsed.withColumn(
        "rejection_reasons",
        build_rejection_reasons(rejection_conditions),
    )

    valid_condition = F.size(F.col("rejection_reasons")) == 0

    quarantine = select_quarantine_rows(
        classified,
        source_columns,
    )

    # Construct the Silver schema in mapping-defined order.
    silver_columns = [
        F.col(
            DERIVED_COLUMNS.get(source_column, source_column)
        ).alias(silver_column)
        for source_column, silver_column in SOURCE_TO_SILVER.items()
    ]

    valid = classified.filter(valid_condition)

    silver = valid.select(*silver_columns)

    # Preserve the existing metric definition: interval quality metrics
    # are calculated over accepted records only.
    invalid_intervals = valid.filter(
        F.col("time_to_culturetime").isNotNull()
        & F.col("_days_before_culture").isNull()
    ).count()

    negative_intervals = valid.filter(
        F.col("_days_before_culture") < 0
    ).count()

    output_rows = silver.count()
    quarantined_rows = quarantine.count()

    metrics = build_row_metrics(
        input_rows=input_rows,
        output_rows=output_rows,
        quarantined_rows=quarantined_rows,
        duplicate_rows_removed=duplicate_rows_removed,
        null_placeholders_converted=placeholder_counts,
        extra_metrics={
            "invalid_intervals": invalid_intervals,
            "negative_intervals": negative_intervals,
        },
    )

    return silver, quarantine, metrics
