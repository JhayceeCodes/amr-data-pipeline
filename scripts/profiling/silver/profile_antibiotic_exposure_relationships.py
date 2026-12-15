
import json
from datetime import date, datetime
from functools import reduce
from operator import and_
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel


PRIOR_PATH = Path("data/silver/silver_prior_medication")
CLASS_PATH = Path("data/silver/silver_antibiotic_class_exposure")
SUBTYPE_PATH = Path("data/silver/silver_antibiotic_subtype_exposure")

OUTPUT_PATH = Path("data/profiling/antibiotic_exposure_relationships")

# Shared attributes used to compare corresponding observations.
MATCH_COLUMNS = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
    "medication",
    "med_category",
    "interval_days",
]

SAMPLE_SIZE = 20


def json_safe(value):
    """Convert Spark/Python values into JSON-serializable values."""
    if isinstance(value, (datetime, date)):
        return value.isoformat()

    if isinstance(value, dict):
        return {key: json_safe(item) for key, item in value.items()}

    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]

    if hasattr(value, "item"):
        return value.item()

    return value


def load_normalized_datasets(spark: SparkSession) -> dict[str, DataFrame]:
    """
    Load the three Silver datasets and normalize their shared column names.

    The source datasets are not modified.
    """
    prior = (
        spark.read.parquet(str(PRIOR_PATH))
        .select(
            "anon_id",
            "encounter_id",
            "culture_order_id",
            "medication",
            "med_category",
            F.col("days_since_prior_medication").alias("interval_days"),
        )
    )

    antibiotic_class = (
        spark.read.parquet(str(CLASS_PATH))
        .select(
            "anon_id",
            "encounter_id",
            "culture_order_id",
            "medication",
            "med_category",
            F.col("days_before_culture").alias("interval_days"),
            "antibiotic_class",
        )
    )

    antibiotic_subtype = (
        spark.read.parquet(str(SUBTYPE_PATH))
        .select(
            "anon_id",
            "encounter_id",
            "culture_order_id",
            "medication",
            "med_category",
            F.col("days_since_prior_medication").alias("interval_days"),
            "subtype",
            "subtype_category",
        )
    )

    return {
        "prior_medication": prior,
        "class_exposure": antibiotic_class,
        "subtype_exposure": antibiotic_subtype,
    }


def profile_interval_groups(df: DataFrame) -> dict:
    """Summarize zero and non-zero interval observations."""
    interval = F.col("interval_days")

    summary = df.agg(
        F.count("*").alias("total_rows"),
        F.count(
            F.when(interval == 0, 1)
        ).alias("zero_interval_rows"),
        F.count(
            F.when(interval > 0, 1)
        ).alias("positive_interval_rows"),
        F.count(
            F.when(interval < 0, 1)
        ).alias("negative_interval_rows"),
        F.countDistinct(
            F.when(interval == 0, F.col("culture_order_id"))
        ).alias("zero_interval_culture_orders"),
        F.countDistinct(
            F.when(interval == 0, F.col("anon_id"))
        ).alias("zero_interval_patients"),
    ).first().asDict()

    zero_distribution = [
        row.asDict()
        for row in (
            df.filter(interval == 0)
            .groupBy("med_category", "medication")
            .count()
            .orderBy(F.desc("count"))
            .limit(SAMPLE_SIZE)
            .collect()
        )
    ]

    return {
        **summary,
        "top_zero_interval_medications": zero_distribution,
    }


def grouped_observation_counts(df: DataFrame) -> DataFrame:
    """
    Count occurrences of each shared observation key.

    Retaining the count allows comparison of row multiplicities instead
    of relying on distinct-key or anti-join results alone.
    """
    return (
        df.groupBy(*MATCH_COLUMNS)
        .count()
        .withColumnRenamed("count", "row_count")
    )


def compare_observation_multiplicities(
    left_df: DataFrame,
    right_df: DataFrame,
    left_name: str,
    right_name: str,
    interval_filter: str | None = None,
) -> dict:
    """
    Compare two datasets using shared observation attributes.

    Classifications:
      matched: same key and same multiplicity
      count_mismatch: same key but different multiplicity
      left_only: key exists only on the left
      right_only: key exists only on the right

    Also calculates matched and unmatched row multiplicities.
    """
    if interval_filter == "zero":
        left_df = left_df.filter(F.col("interval_days") == 0)
        right_df = right_df.filter(F.col("interval_days") == 0)

    elif interval_filter == "positive":
        left_df = left_df.filter(F.col("interval_days") > 0)
        right_df = right_df.filter(F.col("interval_days") > 0)

    left_groups = grouped_observation_counts(left_df).alias("l")
    right_groups = grouped_observation_counts(right_df).alias("r")

    condition = reduce(
        and_,
        [
            F.col(f"l.{column}").eqNullSafe(F.col(f"r.{column}"))
            for column in MATCH_COLUMNS
        ],
    )

    comparison = (
        left_groups.join(right_groups, condition, "full_outer")
        .select(
            *[
                F.coalesce(
                    F.col(f"l.{column}"),
                    F.col(f"r.{column}"),
                ).alias(column)
                for column in MATCH_COLUMNS
            ],
            F.col("l.row_count").alias("left_count"),
            F.col("r.row_count").alias("right_count"),
        )
        .withColumn(
            "left_count",
            F.coalesce(F.col("left_count"), F.lit(0)),
        )
        .withColumn(
            "right_count",
            F.coalesce(F.col("right_count"), F.lit(0)),
        )
        .withColumn(
            "match_status",
            F.when(
                (F.col("left_count") > 0)
                & (F.col("right_count") == 0),
                "left_only",
            )
            .when(
                (F.col("left_count") == 0)
                & (F.col("right_count") > 0),
                "right_only",
            )
            .when(
                F.col("left_count") == F.col("right_count"),
                "matched",
            )
            .otherwise("count_mismatch"),
        )
        .withColumn(
            "matched_rows",
            F.least(F.col("left_count"), F.col("right_count")),
        )
        .withColumn(
            "left_unmatched_rows",
            F.greatest(
                F.col("left_count") - F.col("right_count"),
                F.lit(0),
            ),
        )
        .withColumn(
            "right_unmatched_rows",
            F.greatest(
                F.col("right_count") - F.col("left_count"),
                F.lit(0),
            ),
        )
    )

    summary = comparison.agg(
        F.count("*").alias("comparison_key_count"),
        F.sum(
            F.when(F.col("match_status") == "matched", 1).otherwise(0)
        ).alias("matched_key_count"),
        F.sum(
            F.when(
                F.col("match_status") == "count_mismatch", 1
            ).otherwise(0)
        ).alias("count_mismatch_key_count"),
        F.sum(
            F.when(F.col("match_status") == "left_only", 1).otherwise(0)
        ).alias("left_only_key_count"),
        F.sum(
            F.when(F.col("match_status") == "right_only", 1).otherwise(0)
        ).alias("right_only_key_count"),
        F.sum("matched_rows").alias("matched_rows"),
        F.sum("left_unmatched_rows").alias("left_unmatched_rows"),
        F.sum("right_unmatched_rows").alias("right_unmatched_rows"),
    ).first().asDict()


    samples = {}

    for status in (
        "count_mismatch",
        "left_only",
        "right_only",
    ):
        sample_rows = (
            comparison
            .filter(F.col("match_status") == status)
            .limit(SAMPLE_SIZE)
            .collect()
        )

        # Sort only the small sample locally, after collection.
        samples[status] = sorted(
            [row.asDict() for row in sample_rows],
            key=lambda row: (
                row["left_count"],
                row["right_count"],
            ),
            reverse=True,
        )


    return {
        "left_dataset": left_name,
        "right_dataset": right_name,
        "interval_filter": interval_filter or "all",
        "matching_columns": MATCH_COLUMNS,
        "summary": summary,
        "samples": samples,
    }


def profile_class_subtype_mapping(
    class_df: DataFrame,
    subtype_df: DataFrame,
) -> dict:
    """
    Inspect class/subtype mappings among matching shared observations.

    This is a diagnostic, not an authoritative classification dictionary.
    """
    class_groups = grouped_observation_counts(class_df).alias("c")
    subtype_groups = grouped_observation_counts(subtype_df).alias("s")

    condition = reduce(
        and_,
        [
            F.col(f"c.{column}").eqNullSafe(F.col(f"s.{column}"))
            for column in MATCH_COLUMNS
        ],
    )

    matched = (
        class_groups.join(subtype_groups, condition, "inner")
        .filter(F.col("c.row_count") == F.col("s.row_count"))
        .select(
            *[
                F.col(f"c.{column}").alias(column)
                for column in MATCH_COLUMNS
            ],
            F.col("c.row_count").alias("row_count"),
        )
    )

    class_mapping = (
        class_df.select(
            *MATCH_COLUMNS,
            "antibiotic_class",
        )
        .dropDuplicates()
    )

    subtype_mapping = (
        subtype_df.select(
            *MATCH_COLUMNS,
            "subtype",
            "subtype_category",
        )
        .dropDuplicates()
    )

    observations = (
        matched.select(*MATCH_COLUMNS)
        .join(class_mapping, MATCH_COLUMNS, "inner")
        .join(subtype_mapping, MATCH_COLUMNS, "inner")
    )

    subtype_to_class = (
        observations.groupBy("subtype")
        .agg(
            F.countDistinct("antibiotic_class").alias(
                "distinct_class_count"
            ),
            F.collect_set("antibiotic_class").alias("classes"),
        )
        .orderBy(F.desc("distinct_class_count"), "subtype")
    )

    class_to_subtype = (
        observations.groupBy("antibiotic_class")
        .agg(
            F.countDistinct("subtype").alias(
                "distinct_subtype_count"
            ),
            F.collect_set("subtype").alias("subtypes"),
        )
        .orderBy(F.desc("distinct_subtype_count"), "antibiotic_class")
    )

    return {
        "matched_observation_rows": matched.count(),
        "subtype_to_class": [
            row.asDict()
            for row in subtype_to_class.collect()
        ],
        "class_to_subtype": [
            row.asDict()
            for row in class_to_subtype.collect()
        ],
    }


def profile_relationships(datasets: dict[str, DataFrame]) -> dict:
    """Run the grouped cross-dataset relationship checks."""
    prior = datasets["prior_medication"]
    antibiotic_class = datasets["class_exposure"]
    antibiotic_subtype = datasets["subtype_exposure"]

    for df in datasets.values():
        df.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        dataset_counts = {
            name: df.count()
            for name, df in datasets.items()
        }

        return {
            "dataset_counts": dataset_counts,

            "zero_interval_analysis": {
                "prior_medication": profile_interval_groups(prior),
                "class_exposure": profile_interval_groups(antibiotic_class),
                "subtype_exposure": profile_interval_groups(
                    antibiotic_subtype
                ),
            },

            "prior_medication_reconciliation": {
                "all_intervals": compare_observation_multiplicities(
                    prior,
                    antibiotic_class,
                    "prior_medication",
                    "class_exposure",
                ),
                "zero_intervals": compare_observation_multiplicities(
                    prior,
                    antibiotic_class,
                    "prior_medication",
                    "class_exposure",
                    interval_filter="zero",
                ),
                "positive_intervals": compare_observation_multiplicities(
                    prior,
                    antibiotic_class,
                    "prior_medication",
                    "class_exposure",
                    interval_filter="positive",
                ),
                "subtype_all_intervals": compare_observation_multiplicities(
                    prior,
                    antibiotic_subtype,
                    "prior_medication",
                    "subtype_exposure",
                ),
                "subtype_zero_intervals": compare_observation_multiplicities(
                    prior,
                    antibiotic_subtype,
                    "prior_medication",
                    "subtype_exposure",
                    interval_filter="zero",
                ),
                "subtype_positive_intervals": compare_observation_multiplicities(
                    prior,
                    antibiotic_subtype,
                    "prior_medication",
                    "subtype_exposure",
                    interval_filter="positive",
                ),
            },

            "class_subtype_reconciliation": (
                compare_observation_multiplicities(
                    antibiotic_class,
                    antibiotic_subtype,
                    "class_exposure",
                    "subtype_exposure",
                )
            ),

            "classification_consistency": profile_class_subtype_mapping(
                antibiotic_class,
                antibiotic_subtype,
            ),
        }

    finally:
        for df in datasets.values():
            df.unpersist()


def main():
    spark = (
        SparkSession.builder
        .appName("AntibioticExposureRelationshipProfiling")
        .getOrCreate()
    )

    try:
        datasets = load_normalized_datasets(spark)
        report = profile_relationships(datasets)

        OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

        report_path = OUTPUT_PATH / "relationship_profiling_report.json"
        temp_path = OUTPUT_PATH / "relationship_profiling_report.tmp"

        with temp_path.open("w", encoding="utf-8") as file:
            json.dump(
                json_safe(report),
                file,
                indent=4,
            )

        temp_path.replace(report_path)

        print(f"Relationship report saved to: {report_path}")
        print("Dataset row counts:")

        for name, count in report["dataset_counts"].items():
            print(f"  {name}: {count:,}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
