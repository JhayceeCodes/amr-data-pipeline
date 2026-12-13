
"""Silver transformation for implied susceptibility inference rules."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from amr_pipeline.transformations.common.deduplication import (
    remove_exact_duplicates,
)


SOURCE_COLUMNS = (
    "Organism",
    "Antibiotic",
    "Rule",
)

SOURCE_TO_SILVER = {
    "Organism": "organism",
    "Antibiotic": "antibiotic",
    "Rule": "rule",
}

REQUIRED_COLUMNS = set(SOURCE_COLUMNS)


def _normalize_organism(column: str) -> F.Column:
    """Capitalize the genus and lowercase subsequent organism-name words."""

    words = F.split(F.lower(F.trim(F.col(column))), r"\s+")

    normalized_words = F.transform(
        words,
        lambda word, index: F.when(
            index == 0,
            F.initcap(word),
        ).otherwise(word),
    )

    return F.concat_ws(" ", normalized_words)


def transform_susceptibility_rules(
    source: DataFrame,
) -> tuple[DataFrame, DataFrame, dict[str, int | dict[str, int]]]:
    """Standardize the implied susceptibility reference rules.

    Processing:
        1. Validate the source schema.
        2. Remove exact duplicate source rules across all source columns.
        3. Count literal Null placeholders.
        4. Normalize whitespace and missing-value representations.
        5. Standardize organism and antibiotic names.
        6. Convert rule expressions to lowercase.
        7. Quarantine records with missing required fields.
        8. Return Silver output, quarantine output, and metrics.

    Exact duplicate removal is performed against the original source
    columns before text normalization. Records that become identical
    only after normalization are retained.

    Returns:
        A tuple containing:
            - Standardized Silver DataFrame.
            - Quarantine DataFrame containing original source values.
            - Transformation metrics.
    """

    missing_columns = REQUIRED_COLUMNS - set(source.columns)
    unexpected_columns = set(source.columns) - REQUIRED_COLUMNS

    if missing_columns:
        raise ValueError(
            "Bronze susceptibility rules are missing required columns: "
            f"{sorted(missing_columns)}"
        )

    if unexpected_columns:
        raise ValueError(
            "Bronze susceptibility rules contain unexpected columns: "
            f"{sorted(unexpected_columns)}"
        )

    # Keep a consistent source-column order.
    source = source.select(*SOURCE_COLUMNS)

    # Remove exact duplicate source records across every original column.
    deduplicated, input_rows, duplicate_rows_removed = (
        remove_exact_duplicates(source)
    )

    deduplicated_rows = input_rows - duplicate_rows_removed

    placeholder_expressions = [
        F.sum(
            F.when(F.col(column) == "Null", 1).otherwise(0)
        ).alias(column)
        for column in SOURCE_COLUMNS
    ]

    placeholder_counts = deduplicated.agg(
        *placeholder_expressions
    ).first().asDict()

    null_placeholders_converted = {
        column: int(placeholder_counts[column] or 0)
        for column in SOURCE_COLUMNS
    }

    null_placeholders_converted_total = sum(
        null_placeholders_converted.values()
    )

    cleaned = deduplicated

    for column in SOURCE_COLUMNS:
        cleaned = cleaned.withColumn(
            f"_raw_{column}",
            F.col(column),
        )

        cleaned = cleaned.withColumn(
            column,
            F.when(
                F.col(column).isNull()
                | (F.trim(F.col(column)) == "")
                | (F.col(column) == "Null"),
                F.lit(None).cast("string"),
            ).otherwise(F.trim(F.col(column))),
        )

    cleaned = cleaned.withColumn(
        "Organism",
        _normalize_organism("Organism"),
    )

    cleaned = cleaned.withColumn(
        "Antibiotic",
        F.initcap(F.lower(F.col("Antibiotic"))),
    )

    cleaned = cleaned.withColumn(
        "Rule",
        F.lower(F.col("Rule")),
    )

    rejection_reasons = F.array_compact(
        F.array(
            F.when(
                F.col("Organism").isNull(),
                F.lit("missing_organism"),
            ),
            F.when(
                F.col("Antibiotic").isNull(),
                F.lit("missing_antibiotic"),
            ),
            F.when(
                F.col("Rule").isNull(),
                F.lit("missing_rule"),
            ),
        )
    )

    assessed = cleaned.withColumn(
        "rejection_reasons",
        rejection_reasons,
    )

    rejected_condition = F.size(
        F.col("rejection_reasons")
    ) > 0

    quarantine = assessed.filter(rejected_condition).select(
        *[
            F.col(f"_raw_{column}").alias(column)
            for column in SOURCE_COLUMNS
        ],
        F.col("rejection_reasons"),
    )

    silver = assessed.filter(~rejected_condition).select(
        F.col("Organism").alias("organism"),
        F.col("Antibiotic").alias("antibiotic"),
        F.col("Rule").alias("rule"),
    )

    output_rows = silver.count()
    quarantined_rows = quarantine.count()

    metrics: dict[str, int | dict[str, int]] = {
        "input_rows": int(input_rows),
        "deduplicated_rows": int(deduplicated_rows),
        "duplicate_rows_removed": int(duplicate_rows_removed),
        "output_rows": int(output_rows),
        "quarantined_rows": int(quarantined_rows),
        "null_placeholders_converted_total": int(
            null_placeholders_converted_total
        ),
        "null_placeholders_converted": null_placeholders_converted,
    }

    return silver, quarantine, metrics