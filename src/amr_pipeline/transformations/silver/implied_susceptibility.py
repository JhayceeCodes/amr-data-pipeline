
"""Silver transformation for implied susceptibility observations."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from amr_pipeline.transformations.common.casting import (
    try_cast_bigint,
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
    "organism": "organism",
    "antibiotic": "antibiotic",
    "susceptibility": "susceptibility",
    "implied_susceptibility": "implied_susceptibility",
}

REQUIRED_COLUMNS = set(SOURCE_TO_SILVER)

DERIVED_COLUMNS = {
    "pat_enc_csn_id_coded": "_encounter_id",
    "order_proc_id_coded": "_culture_order_id",
}


def transform_implied_susceptibility(
    source: DataFrame,
) -> tuple[DataFrame, DataFrame, dict]:
    """Transform Bronze implied susceptibility records into Silver.

    Exact full-row duplicates are removed before normalization.
    Exact "Null" placeholders are normalized to SQL NULL. Source
    interpretation values are preserved without remapping.

    Returns:
        A tuple containing the Silver DataFrame, quarantine DataFrame,
        and transformation metrics.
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

    # Normalize placeholders while preserving original values.
    normalized, placeholder_counts = normalize_null_placeholders(
        deduplicated,
        preserve_raw=True,
    )

    # Parse identifiers using shared safe-casting helpers.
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
    )

    # Required identity and observation fields.
    # Susceptibility interpretations intentionally remain nullable.
    rejection_conditions = {
        "missing_anon_id": F.col("anon_id").isNull(),
        "invalid_or_missing_encounter_id": (
            F.col("_encounter_id").isNull()
        ),
        "invalid_or_missing_culture_order_id": (
            F.col("_culture_order_id").isNull()
        ),
        "missing_organism": F.col("organism").isNull(),
        "missing_antibiotic": F.col("antibiotic").isNull(),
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

    # Build the Silver output in dictionary-defined column order.
    silver_columns = [
        F.col(
            DERIVED_COLUMNS.get(source_column, source_column)
        ).alias(silver_column)
        for source_column, silver_column in SOURCE_TO_SILVER.items()
    ]

    silver = assessed.filter(valid_condition).select(*silver_columns)

    output_rows = silver.count()
    quarantined_rows = quarantine.count()

    metrics = build_row_metrics(
        input_rows=input_rows,
        output_rows=output_rows,
        quarantined_rows=quarantined_rows,
        duplicate_rows_removed=duplicate_rows_removed,
        null_placeholders_converted=placeholder_counts,
    )

    return silver, quarantine, metrics
