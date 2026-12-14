
import json
from datetime import date, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel


SOURCE_PATH = Path("data/silver/silver_prior_medication")
OUTPUT_PATH = Path("data/profiling/silver_prior_medication")

IDENTITY_COLUMNS = {
    "anon_id": "distinct_patients",
    "encounter_id": "distinct_encounters",
    "culture_order_id": "distinct_culture_orders",
}

CANDIDATE_GRAIN = [
    "culture_order_id",
    "medication",
    "med_category",
]

OBSERVATION_GRAIN = [
    *CANDIDATE_GRAIN,
    "days_since_prior_medication",
]

INTERVAL_COLUMN = "days_since_prior_medication"

CATEGORICAL_COLUMNS = [
    "med_category",
    "medication",
]


def json_safe(value):
    """Convert values into JSON-serializable Python objects."""
    if isinstance(value, (datetime, date)):
        return value.isoformat()

    if hasattr(value, "item"):
        return value.item()

    return value


def profile_missing_values(df: DataFrame) -> dict:
    """Count missing values in every column."""
    expressions = [
        F.count(F.when(F.col(column).isNull(), 1)).alias(column)
        for column in df.columns
    ]

    return df.agg(*expressions).first().asDict()


def profile_distinct_values(df: DataFrame) -> dict:
    """Estimate the number of distinct values in every column."""
    expressions = [
        F.approx_count_distinct(column).alias(column)
        for column in df.columns
    ]

    return df.agg(*expressions).first().asDict()


def profile_identity_counts(df: DataFrame) -> dict:
    """Calculate exact distinct identity counts."""
    expressions = [
        F.countDistinct(column).alias(alias)
        for column, alias in IDENTITY_COLUMNS.items()
    ]

    return df.agg(*expressions).first().asDict()


def profile_repeated_groups(
    df: DataFrame,
    columns: list[str],
    sample_size: int = 20,
) -> dict:
    """
    Identify repeated groups at a proposed grain.

    Repeated groups are not necessarily exact duplicates.
    """
    repeated = (
        df.groupBy(*columns)
        .count()
        .filter(F.col("count") > 1)
    )

    summary = repeated.agg(
        F.count("*").alias("repeated_group_count"),
        F.sum("count").alias("rows_in_repeated_groups"),
        F.sum(F.col("count") - 1).alias("excess_rows"),
    ).first()

    sample = [
        row.asDict()
        for row in repeated.orderBy(
            F.desc("count")
        ).limit(sample_size).collect()
    ]

    return {
        "columns": columns,
        "repeated_group_count": summary["repeated_group_count"] or 0,
        "rows_in_repeated_groups": summary["rows_in_repeated_groups"] or 0,
        "excess_rows": summary["excess_rows"] or 0,
        "sample": sample,
    }


def profile_interval(
    df: DataFrame,
    column: str,
) -> dict:
    """Profile the prior medication interval."""
    interval = F.col(column)

    summary = df.agg(
        F.count(interval).alias("non_null_count"),
        F.count(F.when(interval.isNull(), 1)).alias("missing_values"),
        F.min(interval).alias("minimum"),
        F.percentile_approx(interval, 0.25).alias("p25"),
        F.percentile_approx(interval, 0.50).alias("median"),
        F.percentile_approx(interval, 0.75).alias("p75"),
        F.max(interval).alias("maximum"),
        F.mean(interval).alias("mean"),
        F.stddev(interval).alias("stddev"),
        F.count(
            F.when(interval < 0, 1)
        ).alias("negative_values"),
        F.count(
            F.when(interval == 0, 1)
        ).alias("zero_values"),
    ).first().asDict()

    frequent_values = [
        row.asDict()
        for row in (
            df.groupBy(column)
            .count()
            .orderBy(F.desc("count"))
            .limit(20)
            .collect()
        )
    ]

    return {
        "column": column,
        "unit": "Not independently inferred by this profiler",
        "summary": summary,
        "most_frequent_values": frequent_values,
    }


def profile_categorical_distributions(
    df: DataFrame,
    columns: list[str],
    limit: int = 30,
) -> dict:
    """Profile distinct counts and frequent categorical values."""
    results = {}

    for column in columns:
        distinct_count = (
            df.agg(
                F.approx_count_distinct(column).alias("distinct_count")
            )
            .first()["distinct_count"]
        )

        top_values = [
            row.asDict()
            for row in (
                df.groupBy(column)
                .count()
                .orderBy(F.desc("count"))
                .limit(limit)
                .collect()
            )
        ]

        results[column] = {
            "approx_distinct_values": distinct_count,
            "top_values": top_values,
        }

    return results


def profile_dataset(df: DataFrame) -> dict:
    """Run the complete prior medication profiling workflow."""
    df.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        total_rows = df.count()

        return {
            "dataset": "silver_prior_medication",
            "source_path": str(SOURCE_PATH),
            "total_rows": total_rows,
            "column_count": len(df.columns),
            "schema": [
                {
                    "column": field.name,
                    "data_type": field.dataType.simpleString(),
                    "nullable": field.nullable,
                }
                for field in df.schema.fields
            ],
            "missing_values": profile_missing_values(df),
            "distinct_values": profile_distinct_values(df),
            "identity_counts": profile_identity_counts(df),
            "prior_medication_interval": profile_interval(
                df,
                INTERVAL_COLUMN,
            ),
            "candidate_grain": profile_repeated_groups(
                df,
                CANDIDATE_GRAIN,
            ),
            "observation_grain": profile_repeated_groups(
                df,
                OBSERVATION_GRAIN,
            ),
            "categorical_distributions": profile_categorical_distributions(
                df,
                CATEGORICAL_COLUMNS,
            ),
        }

    finally:
        df.unpersist()


def main():
    spark = (
        SparkSession.builder
        .appName("SilverPriorMedicationProfiling")
        .getOrCreate()
    )

    try:
        df = spark.read.parquet(str(SOURCE_PATH))

        report = profile_dataset(df)

        OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

        report_path = OUTPUT_PATH / "profiling_report.json"
        temp_path = OUTPUT_PATH / "profiling_report.tmp"

        with temp_path.open("w", encoding="utf-8") as file:
            json.dump(
                report,
                file,
                indent=4,
                default=json_safe,
            )

        temp_path.replace(report_path)

        print(f"Profiling report saved to: {report_path}")
        print(f"Total rows: {report['total_rows']:,}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
