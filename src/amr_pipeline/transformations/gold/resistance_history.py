"""Gold transformation for microbial resistance history."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


REQUIRED_COLUMNS = {
    "anon_id",
    "encounter_id",
    "culture_order_id",
    "culture_time",
    "organism",
    "antibiotic",
    "resistant_time_to_culturetime",
}

ORGANISM_CORRECTIONS = {
    "CHRYSEOMONAS LUTEOLA": "PSEUDOMONAS LUTEOLA",
    "NORCARDIA WALLACEI": "NOCARDIA WALLACEI",
    "COMOMONAS": "COMAMONAS",
}


def transform_resistance_history(
    silver_df: DataFrame,
) -> tuple[DataFrame, dict[str, int]]:
    """Transform Silver microbial resistance observations into Gold."""

    missing_columns = REQUIRED_COLUMNS.difference(silver_df.columns)
    if missing_columns:
        raise ValueError(
            "Silver microbial resistance is missing required columns: "
            f"{sorted(missing_columns)}"
        )

    # Remove ZZ or ZZZ only when it occurs at the beginning.
    prefix_cleaned = F.regexp_replace(
        F.col("organism"),
        r"^(?:ZZZ|ZZ)",
        "",
    )

    # Build a Spark map for the explicitly approved corrections.
    correction_map = F.create_map(
        *[
            item
            for source, target in ORGANISM_CORRECTIONS.items()
            for item in (F.lit(source), F.lit(target))
        ]
    )

    standardized_organism = F.coalesce(
        correction_map[prefix_cleaned],
        prefix_cleaned,
    )

    transformed_df = (
        silver_df
        .withColumn(
            "_prefix_cleaned_organism",
            prefix_cleaned,
        )
        .withColumn(
            "organism_standardized",
            standardized_organism,
        )
        .withColumnRenamed(
            "resistant_time_to_culturetime",
            "resistance_to_culture_days",
        )
    )

    interval = F.col("resistance_to_culture_days")

    resistance_interval_bucket = (
        F.when(interval.isNull(), "missing")
        .when(interval < 0, "invalid_negative_interval")
        .when(interval <= 365, "less_than_1_year")
        .when(interval <= 1095, "1_to_3_years")
        .when(interval <= 1826, "3_to_5_years")
        .when(interval <= 3652, "5_to_10_years")
        .otherwise("10_plus_years")
    )

    transformed_df = transformed_df.withColumn(
        "resistance_interval_year_bucket",
        resistance_interval_bucket,
    )

    # Collect transformation metrics before dropping the helper column.
    metrics_row = transformed_df.agg(
        F.count(F.lit(1)).alias("input_rows"),

        F.sum(
            F.when(
                F.col("organism") != F.col("_prefix_cleaned_organism"),
                1,
            ).otherwise(0)
        ).alias("prefix_affected_rows"),

        F.sum(
            F.when(
                F.col("_prefix_cleaned_organism").isin(
                    *ORGANISM_CORRECTIONS.keys()
                ),
                1,
            ).otherwise(0)
        ).alias("correction_affected_rows"),

        F.sum(
            F.when(
                F.col("organism") != F.col("organism_standardized"),
                1,
            ).otherwise(0)
        ).alias("standardized_rows"),

        F.sum(
            F.when(interval < 0, 1).otherwise(0)
        ).alias("negative_interval_rows"),

        F.sum(
            F.when(interval == 0, 1).otherwise(0)
        ).alias("zero_interval_rows"),

        F.sum(
            F.when(interval.isNull(), 1).otherwise(0)
        ).alias("missing_interval_rows"),
    ).first()

    metrics = {
        key: int(metrics_row[key] or 0)
        for key in (
            "input_rows",
            "prefix_affected_rows",
            "correction_affected_rows",
            "standardized_rows",
            "negative_interval_rows",
            "zero_interval_rows",
            "missing_interval_rows",
        )
    }

    gold_df = transformed_df.drop(
        "_prefix_cleaned_organism",
        "organism",
    )

    gold_df = gold_df.withColumnRenamed(
        "organism_standardized",
        "organism",
    )



    metrics["output_rows"] = metrics["input_rows"]

    return gold_df, metrics
