
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.storagelevel import StorageLevel


DEFAULT_INPUT = "data/silver/silver_culture_cohort"
DEFAULT_OUTPUT = "data/profiling/silver_culture_cohort"

IDENTIFIER_COLUMNS = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
]

CATEGORICAL_COLUMNS = [
    "care_setting",
    "culture_type",
    "was_positive",
    "organism",
    "antibiotic",
    "susceptibility",
]

TEMPORAL_COLUMN = "culture_time"

REQUIRED_COLUMNS = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
    "culture_time",
    "care_setting",
    "culture_type",
    "was_positive",
    "organism",
    "antibiotic",
    "susceptibility",
]


def validate_schema(df: DataFrame) -> None:
    """Ensure that the expected cohort columns exist."""

    missing_columns = sorted(set(REQUIRED_COLUMNS) - set(df.columns))

    if missing_columns:
        raise ValueError(
            f"Silver cohort is missing required columns: {missing_columns}"
        )


def write_parquet(
    df: DataFrame,
    output_path: Path,
) -> None:
    """Write a profiling result as Parquet."""

    output_path.parent.mkdir(parents=True, exist_ok=True)

    (
        df.write
        .mode("overwrite")
        .parquet(str(output_path))
    )


def write_json(
    data: dict[str, Any],
    output_path: Path,
) -> None:
    """Write the main profiling report as JSON."""

    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", encoding="utf-8") as file:
        json.dump(
            data,
            file,
            indent=4,
            default=str,
        )


# ---------------------------------------------------------------------
# A. MISSING-VALUE ANALYSIS
# ---------------------------------------------------------------------


def profile_missing_values(
    df: DataFrame,
    output_path: Path,
) -> dict[str, dict[str, Any]]:
    """
    Calculate NULL and blank-string counts for every column.

    Blank strings are reported separately from SQL NULL values.
    """

    total_rows = df.count()

    expressions = []

    for index, field in enumerate(df.schema.fields):
        column = F.col(field.name)

        expressions.append(
            F.sum(
                F.when(column.isNull(), 1).otherwise(0)
            ).alias(f"null_{index}")
        )

        if isinstance(field.dataType, StringType):
            expressions.append(
                F.sum(
                    F.when(
                        column.isNotNull()
                        & (F.trim(column) == ""),
                        1,
                    ).otherwise(0)
                ).alias(f"blank_{index}")
            )

    result = df.agg(*expressions).first()

    profile = {}

    for index, field in enumerate(df.schema.fields):
        null_count = int(result[f"null_{index}"] or 0)

        blank_count = 0

        if isinstance(field.dataType, StringType):
            blank_count = int(result[f"blank_{index}"] or 0)

        non_null_count = total_rows - null_count

        profile[field.name] = {
            "total_records": total_rows,
            "null_records": null_count,
            "null_percentage": round(
                (null_count / total_rows * 100) if total_rows else 0,
                2,
            ),
            "non_null_records": non_null_count,
            "blank_records": blank_count,
            "blank_percentage": round(
                (blank_count / total_rows * 100) if total_rows else 0,
                2,
            ),
        }

    rows = [
        (
            column,
            values["total_records"],
            values["null_records"],
            values["null_percentage"],
            values["non_null_records"],
            values["blank_records"],
            values["blank_percentage"],
        )
        for column, values in profile.items()
    ]

    missing_df = df.sparkSession.createDataFrame(
        rows,
        schema=[
            "column_name",
            "total_records",
            "null_records",
            "null_percentage",
            "non_null_records",
            "blank_records",
            "blank_percentage",
        ],
    )

    write_parquet(
        missing_df,
        output_path / "missing_values",
    )

    return profile


# ---------------------------------------------------------------------
# B. CATEGORICAL DISTRIBUTIONS
# ---------------------------------------------------------------------


def profile_categorical_distributions(
    df: DataFrame,
    output_path: Path,
) -> dict[str, int]:
    """
    Generate frequency distributions for categorical columns.

    Each column receives its own Parquet output.
    NULL values are retained as a category.
    """

    distinct_counts = {}

    for column_name in CATEGORICAL_COLUMNS:
        distribution = (
            df.groupBy(column_name)
            .agg(F.count("*").alias("record_count"))
            .orderBy(F.desc("record_count"))
        )

        write_parquet(
            distribution,
            output_path / "categorical_distributions" / column_name,
        )

        distinct_counts[column_name] = (
            df.select(column_name)
            .distinct()
            .count()
        )

    return distinct_counts


def profile_string_quality(
    df: DataFrame,
    output_path: Path,
) -> dict[str, dict[str, int]]:
    """
    Identify whitespace and casing variations in string columns.

    This is diagnostic only. It does not standardise the data.
    """

    string_columns = [
        field.name
        for field in df.schema.fields
        if isinstance(field.dataType, StringType)
    ]

    quality_summary = {}

    for column_name in string_columns:
        column = F.col(column_name)

        metrics = df.agg(
            F.count(
                F.when(
                    column.isNotNull()
                    & (column != F.trim(column)),
                    1,
                )
            ).alias("surrounding_whitespace"),

            F.count(
                F.when(
                    column.isNotNull()
                    & (column != F.lower(column)),
                    1,
                )
            ).alias("not_lowercase"),

            F.count(
                F.when(
                    column.isNotNull()
                    & (column != F.upper(column)),
                    1,
                )
            ).alias("not_uppercase"),
        ).first()

        quality_summary[column_name] = {
            "surrounding_whitespace": int(
                metrics["surrounding_whitespace"] or 0
            ),
            "not_lowercase": int(metrics["not_lowercase"] or 0),
            "not_uppercase": int(metrics["not_uppercase"] or 0),
        }

        # Identify values that differ only by case or surrounding
        # whitespace. These are candidate representation inconsistencies.
        variants = (
            df.select(
                F.lower(F.trim(column)).alias("normalized_value"),
                column.alias("original_value"),
            )
            .filter(
                F.col("normalized_value").isNotNull()
                & (F.col("normalized_value") != "")
            )
            .groupBy("normalized_value")
            .agg(
                F.countDistinct("original_value").alias(
                    "distinct_original_values"
                ),
                F.count("*").alias("record_count"),
            )
            .filter(F.col("distinct_original_values") > 1)
            .orderBy(F.desc("distinct_original_values"))
        )

        write_parquet(
            variants,
            output_path / "string_variants" / column_name,
        )

    return quality_summary


# ---------------------------------------------------------------------
# C. TEMPORAL DISTRIBUTION
# ---------------------------------------------------------------------


def profile_temporal_distribution(
    df: DataFrame,
    output_path: Path,
) -> dict[str, Any]:
    """Profile culture_time and derive annual/monthly distributions."""

    timestamp = F.col(TEMPORAL_COLUMN)

    temporal_summary = df.agg(
        F.min(timestamp).alias("earliest_culture_time"),
        F.max(timestamp).alias("latest_culture_time"),
        F.count(
            F.when(timestamp.isNull(), 1)
        ).alias("missing_timestamps"),
    ).first()

    # Annual distribution.
    yearly = (
        df.filter(timestamp.isNotNull())
        .withColumn("culture_year", F.year(timestamp))
        .groupBy("culture_year")
        .agg(F.count("*").alias("record_count"))
        .orderBy("culture_year")
    )

    write_parquet(
        yearly,
        output_path / "temporal" / "yearly_distribution",
    )

    # Monthly distribution.
    monthly = (
        df.filter(timestamp.isNotNull())
        .withColumn("culture_year", F.year(timestamp))
        .withColumn("culture_month", F.month(timestamp))
        .groupBy("culture_year", "culture_month")
        .agg(F.count("*").alias("record_count"))
        .orderBy("culture_year", "culture_month")
    )

    write_parquet(
        monthly,
        output_path / "temporal" / "monthly_distribution",
    )

    return {
        "earliest_culture_time": temporal_summary[
            "earliest_culture_time"
        ],
        "latest_culture_time": temporal_summary[
            "latest_culture_time"
        ],
        "missing_timestamps": int(
            temporal_summary["missing_timestamps"] or 0
        ),
        "timestamp_limitation": (
            "Culture timestamps are jittered for de-identification. "
            "Derived years and months should be interpreted as "
            "approximate temporal distributions."
        ),
    }


# ---------------------------------------------------------------------
# D. GRAIN AND UNIQUENESS
# ---------------------------------------------------------------------


def profile_grain_and_uniqueness(
    df: DataFrame,
    output_path: Path,
) -> dict[str, Any]:
    """
    Profile identifiers, exact duplicates, and repeated observations.

    Does not remove any records.
    """

    distinct_expressions = [
        F.countDistinct(F.col(column)).alias(column)
        for column in IDENTIFIER_COLUMNS
    ]

    identifier_counts = df.agg(*distinct_expressions).first()

    # Count distinct organism-antibiotic pairs.
    # Incomplete pairs are excluded from this particular count.
    complete_pairs = df.filter(
        F.col("organism").isNotNull()
        & F.col("antibiotic").isNotNull()
        & (F.trim(F.col("organism")) != "")
        & (F.trim(F.col("antibiotic")) != "")
    )

    distinct_pair_count = (
        complete_pairs
        .select("organism", "antibiotic")
        .distinct()
        .count()
    )

    # Frequency of organism-antibiotic combinations across the dataset.
    pair_distribution = (
        complete_pairs
        .groupBy("organism", "antibiotic")
        .agg(F.count("*").alias("record_count"))
        .orderBy(F.desc("record_count"))
    )

    write_parquet(
        pair_distribution,
        output_path / "grain" / "organism_antibiotic_distribution",
    )

    # Repeated organism-antibiotic observations within the same
    # culture order.
    repeated_within_order = (
        complete_pairs
        .filter(F.col("culture_order_id").isNotNull())
        .groupBy(
            "culture_order_id",
            "organism",
            "antibiotic",
        )
        .agg(F.count("*").alias("record_count"))
        .filter(F.col("record_count") > 1)
        .orderBy(F.desc("record_count"))
    )

    repeated_summary = repeated_within_order.agg(
        F.count("*").alias("repeated_groups"),
        F.sum("record_count").alias("records_in_repeated_groups"),
        F.sum(
            F.col("record_count") - 1
        ).alias("excess_repeated_records"),
    ).first()

    write_parquet(
        repeated_within_order,
        output_path / "grain" / "repeated_within_culture_order",
    )

    # Exact duplicate rows across every column.
    # This can be computationally expensive on a large dataset.
    exact_duplicate_groups = (
        df.groupBy(*df.columns)
        .agg(F.count("*").alias("record_count"))
        .filter(F.col("record_count") > 1)
    )

    duplicate_summary = exact_duplicate_groups.agg(
        F.count("*").alias("duplicate_groups"),
        F.sum("record_count").alias("records_in_duplicate_groups"),
        F.sum(
            F.col("record_count") - 1
        ).alias("excess_duplicate_records"),
    ).first()

    write_parquet(
        exact_duplicate_groups,
        output_path / "grain" / "exact_duplicate_groups",
    )

    return {
        "distinct_anon_id": int(
            identifier_counts["anon_id"] or 0
        ),
        "distinct_encounter_id": int(
            identifier_counts["encounter_id"] or 0
        ),
        "distinct_culture_order_id": int(
            identifier_counts["culture_order_id"] or 0
        ),
        "distinct_complete_organism_antibiotic_pairs": (
            distinct_pair_count
        ),
        "repeated_within_culture_order": {
            "repeated_groups": int(
                repeated_summary["repeated_groups"] or 0
            ),
            "records_in_repeated_groups": int(
                repeated_summary["records_in_repeated_groups"] or 0
            ),
            "excess_repeated_records": int(
                repeated_summary["excess_repeated_records"] or 0
            ),
        },
        "exact_duplicates": {
            "duplicate_groups": int(
                duplicate_summary["duplicate_groups"] or 0
            ),
            "records_in_duplicate_groups": int(
                duplicate_summary["records_in_duplicate_groups"] or 0
            ),
            "excess_duplicate_records": int(
                duplicate_summary["excess_duplicate_records"] or 0
            ),
        },
    }


# ---------------------------------------------------------------------
# E. CROSS-COLUMN CONSISTENCY
# ---------------------------------------------------------------------


def profile_cross_column_consistency(
    df: DataFrame,
    output_path: Path,
) -> dict[str, int]:
    """
    Count potentially inconsistent relationships between columns.

    These are investigation flags, not automatic rejection rules.
    """

    organism_present = (
        F.col("organism").isNotNull()
        & (F.trim(F.col("organism")) != "")
    )

    antibiotic_present = (
        F.col("antibiotic").isNotNull()
        & (F.trim(F.col("antibiotic")) != "")
    )

    susceptibility_present = (
        F.col("susceptibility").isNotNull()
        & (F.trim(F.col("susceptibility")) != "")
    )

    checks = {
        "positive_culture_missing_organism": (
            (F.col("was_positive") == True)
            & ~organism_present
        ),
        "negative_culture_with_organism": (
            (F.col("was_positive") == False)
            & organism_present
        ),
        "susceptibility_without_antibiotic": (
            susceptibility_present
            & ~antibiotic_present
        ),
        "antibiotic_without_organism": (
            antibiotic_present
            & ~organism_present
        ),
        "susceptibility_on_negative_culture": (
            (F.col("was_positive") == False)
            & susceptibility_present
        ),
        "positive_culture_missing_susceptibility": (
            (F.col("was_positive") == True)
            & ~susceptibility_present
        ),
    }

    expressions = [
        F.count(
            F.when(condition, 1)
        ).alias(name)
        for name, condition in checks.items()
    ]

    result = df.agg(*expressions).first()

    summary = {
        name: int(result[name] or 0)
        for name in checks
    }

    # Persist a small summary table for convenient inspection.
    consistency_df = df.sparkSession.createDataFrame(
        list(summary.items()),
        ["check_name", "record_count"],
    )

    write_parquet(
        consistency_df,
        output_path / "consistency" / "summary",
    )

    return summary


# ---------------------------------------------------------------------
# MAIN PROFILING ORCHESTRATION
# ---------------------------------------------------------------------


def profile_silver_cohort(
    spark: SparkSession,
    input_path: str,
    output_path: str,
) -> None:
    """Run all Silver cohort profiling activities."""

    input_directory = Path(input_path)
    output_directory = Path(output_path)

    if not input_directory.exists():
        raise FileNotFoundError(
            f"Silver cohort path does not exist: {input_path}"
        )

    output_directory.mkdir(parents=True, exist_ok=True)

    print("=" * 70)
    print("SILVER CULTURE COHORT PROFILING")
    print("=" * 70)

    df = (
        spark.read
        .parquet(input_path)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    try:
        validate_schema(df)

        total_rows = df.count()
        total_columns = len(df.columns)

        print(f"Total records: {total_rows:,}")
        print(f"Total columns: {total_columns}")

        print("\n[A] Missing-value analysis...")
        missing_profile = profile_missing_values(
            df,
            output_directory,
        )

        print("\n[B] Categorical distributions...")
        categorical_profile = profile_categorical_distributions(
            df,
            output_directory,
        )

        print("    Checking string representation quality...")
        string_quality = profile_string_quality(
            df,
            output_directory,
        )

        print("\n[C] Temporal distribution...")
        temporal_profile = profile_temporal_distribution(
            df,
            output_directory,
        )

        print("\n[D] Grain and uniqueness...")
        grain_profile = profile_grain_and_uniqueness(
            df,
            output_directory,
        )

        print("\n[E] Cross-column consistency...")
        consistency_profile = profile_cross_column_consistency(
            df,
            output_directory,
        )

        report = {
            "dataset": "silver_culture_cohort",
            "source_path": input_path,
            "profiled_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "total_records": total_rows,
            "total_columns": total_columns,
            "columns": df.columns,
            "missing_values": missing_profile,
            "categorical_distinct_counts": categorical_profile,
            "string_quality": string_quality,
            "temporal_distribution": temporal_profile,
            "grain_and_uniqueness": grain_profile,
            "cross_column_consistency": consistency_profile,
        }

        report_path = output_directory / "profiling_report.json"

        write_json(report, report_path)

        print("\n" + "=" * 70)
        print("PROFILING COMPLETED")
        print("=" * 70)
        print(f"Records profiled: {total_rows:,}")
        print(f"Report: {report_path}")
        print(f"Outputs: {output_directory}")

    finally:
        df.unpersist()


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Profile the Silver culture cohort dataset."
    )

    parser.add_argument(
        "--input",
        default=DEFAULT_INPUT,
        help="Path to the Silver culture cohort Parquet dataset.",
    )

    parser.add_argument(
        "--output",
        default=DEFAULT_OUTPUT,
        help="Directory for profiling reports and outputs.",
    )

    return parser.parse_args()


def main() -> None:
    args = parse_arguments()

    spark = (
        SparkSession.builder
        .appName("SilverCultureCohortProfiling")
        .getOrCreate()
    )

    try:
        profile_silver_cohort(
            spark=spark,
            input_path=args.input,
            output_path=args.output,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
