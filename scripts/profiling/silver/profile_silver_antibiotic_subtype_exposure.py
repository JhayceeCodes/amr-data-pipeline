
"""Profile the Silver antibiotic subtype exposure dataset."""

import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.storagelevel import StorageLevel


SOURCE_PATH = Path("data/silver/silver_antibiotic_subtype_exposure")
OUTPUT_PATH = Path("data/profiling/silver_antibiotic_subtype_exposure")

CANDIDATE_GRAIN = [
    "culture_order_id",
    "medication",
    "subtype",
]

OBSERVATION_GRAIN = [
    *CANDIDATE_GRAIN,
    "subtype_category",
    "days_since_prior_medication",
]

INTERVAL_COLUMN = "days_since_prior_medication"

CATEGORICAL_COLUMNS = [
    "med_category",
    "medication",
    "subtype",
    "subtype_category",
]


def json_safe(value):
    """Convert Spark/Python values into JSON-compatible values."""
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def profile_missing_values(df: DataFrame, columns: list[str]) -> dict:
    """Count missing values for every column."""

    row = df.agg(
        *[
            F.count(
                F.when(F.col(column).isNull(), 1)
            ).alias(column)
            for column in columns
        ]
    ).first()

    return {
        column: int(row[column])
        for column in columns
    }


def profile_distinct_values(df: DataFrame, columns: list[str]) -> dict:
    """Estimate distinct values for every column."""

    row = df.agg(
        *[
            F.approx_count_distinct(column).alias(column)
            for column in columns
        ]
    ).first()

    return {
        column: int(row[column] or 0)
        for column in columns
    }


def profile_repeated_groups(
    df: DataFrame,
    grain_columns: list[str],
) -> dict:
    """Profile repeated combinations for a candidate grain."""

    repeated_groups = (
        df.groupBy(*grain_columns)
        .count()
        .filter(F.col("count") > 1)
    )

    summary = repeated_groups.agg(
        F.count(F.lit(1)).alias("repeated_group_count"),
        F.sum("count").alias("rows_in_repeated_groups"),
        F.sum(F.col("count") - 1).alias("excess_rows"),
    ).first()

    sample = [
        {
            **{
                column: json_safe(row[column])
                for column in grain_columns
            },
            "count": int(row["count"]),
        }
        for row in (
            repeated_groups
            .orderBy(F.desc("count"))
            .limit(20)
            .collect()
        )
    ]

    return {
        "columns": grain_columns,
        "repeated_group_count": int(
            summary["repeated_group_count"] or 0
        ),
        "rows_in_repeated_groups": int(
            summary["rows_in_repeated_groups"] or 0
        ),
        "excess_rows": int(summary["excess_rows"] or 0),
        "sample": sample,
    }


def profile_interval(df: DataFrame) -> dict:
    """Profile the exposure interval without imposing time categories."""

    interval_stats = df.agg(
        F.count(INTERVAL_COLUMN).alias("non_null_count"),
        F.count(
            F.when(F.col(INTERVAL_COLUMN).isNull(), 1)
        ).alias("missing_values"),
        F.min(INTERVAL_COLUMN).alias("minimum"),
        F.expr(
            f"percentile_approx({INTERVAL_COLUMN}, 0.25)"
        ).alias("p25"),
        F.expr(
            f"percentile_approx({INTERVAL_COLUMN}, 0.50)"
        ).alias("median"),
        F.expr(
            f"percentile_approx({INTERVAL_COLUMN}, 0.75)"
        ).alias("p75"),
        F.max(INTERVAL_COLUMN).alias("maximum"),
        F.avg(INTERVAL_COLUMN).alias("mean"),
        F.stddev(INTERVAL_COLUMN).alias("stddev"),
        F.count(
            F.when(F.col(INTERVAL_COLUMN) < 0, 1)
        ).alias("negative_values"),
        F.count(
            F.when(F.col(INTERVAL_COLUMN) == 0, 1)
        ).alias("zero_values"),
    ).first()

    interval_summary = {
        key: json_safe(interval_stats[key])
        for key in interval_stats.asDict()
    }

    frequent_intervals = [
        {
            INTERVAL_COLUMN: json_safe(row[INTERVAL_COLUMN]),
            "count": int(row["count"]),
        }
        for row in (
            df.groupBy(INTERVAL_COLUMN)
            .count()
            .orderBy(F.desc("count"))
            .limit(20)
            .collect()
        )
    ]

    return {
        "column": INTERVAL_COLUMN,
        "unit": "Not independently inferred by this profiler",
        "summary": interval_summary,
        "most_frequent_values": frequent_intervals,
    }


def profile_categorical_distributions(
    df: DataFrame,
    columns: list[str],
) -> dict:
    """Profile categorical columns and their most frequent values."""

    results = {}

    for column in columns:
        distinct_count = df.agg(
            F.approx_count_distinct(column).alias("distinct_count")
        ).first()["distinct_count"]

        frequencies = [
            {
                "value": json_safe(row[column]),
                "count": int(row["count"]),
            }
            for row in (
                df.groupBy(column)
                .count()
                .orderBy(F.desc("count"))
                .limit(30)
                .collect()
            )
        ]

        results[column] = {
            "approx_distinct_values": int(distinct_count or 0),
            "top_values": frequencies,
        }

    return results


def profile_dataset(spark: SparkSession) -> dict:
    """Generate a profiling report for antibiotic subtype exposure."""

    df = spark.read.parquet(str(SOURCE_PATH))
    df.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        total_rows = df.count()
        columns = df.columns

        schema = [
            {
                "column": field.name,
                "data_type": field.dataType.simpleString(),
                "nullable": field.nullable,
            }
            for field in df.schema.fields
        ]

        identity_counts = df.agg(
            F.countDistinct("anon_id").alias("distinct_patients"),
            F.countDistinct("encounter_id").alias(
                "distinct_encounters"
            ),
            F.countDistinct("culture_order_id").alias(
                "distinct_culture_orders"
            ),
        ).first()

        return {
            "dataset": "silver_antibiotic_subtype_exposure",
            "source_path": str(SOURCE_PATH),
            "total_rows": total_rows,
            "column_count": len(columns),
            "schema": schema,
            "missing_values": profile_missing_values(df, columns),
            "distinct_values": profile_distinct_values(df, columns),
            "identity_counts": {
                key: int(value)
                for key, value in identity_counts.asDict().items()
            },
            "exposure_interval": profile_interval(df),
            "candidate_grain": profile_repeated_groups(
                df, CANDIDATE_GRAIN
            ),
            "observation_grain": profile_repeated_groups(
                df, OBSERVATION_GRAIN
            ),
            "categorical_distributions": (
                profile_categorical_distributions(
                    df, CATEGORICAL_COLUMNS
                )
            ),
        }

    finally:
        df.unpersist()


def main():
    """Run profiling and persist the report."""

    OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("SilverAntibioticSubtypeExposureProfiling")
        .getOrCreate()
    )

    try:
        report = profile_dataset(spark)

        report_path = OUTPUT_PATH / "profiling_report.json"
        temporary_path = OUTPUT_PATH / "profiling_report.tmp"

        with temporary_path.open("w", encoding="utf-8") as file:
            json.dump(
                report,
                file,
                indent=4,
                ensure_ascii=False,
            )

        temporary_path.replace(report_path)

        print(f"Profiling completed: {report_path}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
