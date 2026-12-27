
"""Gold dataset transformation for antimicrobial (antibiotic-focused) susceptibility trends."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


REQUIRED_COLUMNS = {
    "was_positive",
    "organism",
    "antibiotic",
    "susceptibility",
    "culture_time",
}


def transform_antibiotic_susceptibility_trends(
    silver_df: DataFrame,
) -> tuple[DataFrame, dict]:
    """Build the Gold antibiotic susceptibility trends dataset."""

    missing_columns = REQUIRED_COLUMNS.difference(silver_df.columns)

    if missing_columns:
        raise ValueError(
            "Silver cohort is missing required columns: "
            f"{sorted(missing_columns)}"
        )

    eligibility_condition = (
        (F.col("was_positive") == F.lit(True))
        & F.col("organism").isNotNull()
        & F.col("antibiotic").isNotNull()
        & F.col("susceptibility").isNotNull()
    )

    # Retain only eligible susceptibility observations.
    eligible_df = silver_df.filter(eligibility_condition)

    # Derive temporal attributes for trend analysis.
    gold_df = (
        eligible_df
        .withColumn("culture_year", F.year("culture_time"))
        .withColumn("culture_month", F.month("culture_time"))
        .withColumn(
            "culture_year_month",
            F.date_format("culture_time", "yyyy-MM"),
        )
    )

    # Calculate metrics in a single aggregation.
    row_counts = silver_df.agg(
        F.count(F.lit(1)).alias("input_rows"),
        F.coalesce(
            F.sum(
                F.when(eligibility_condition, 1).otherwise(0)
            ),
            F.lit(0),
        ).alias("eligible_rows"),
    ).first()

    input_rows = int(row_counts["input_rows"])
    eligible_rows = int(row_counts["eligible_rows"])

    metrics = {
        "input_rows": input_rows,
        "eligible_rows": eligible_rows,
        "excluded_rows": input_rows - eligible_rows,
        "output_rows": gold_df.count(),
    }

    metrics["reconciliation_passed"] = (
            metrics["input_rows"]
            == metrics["eligible_rows"] + metrics["excluded_rows"]
            and metrics["eligible_rows"] == metrics["output_rows"]
    )

    return gold_df, metrics
