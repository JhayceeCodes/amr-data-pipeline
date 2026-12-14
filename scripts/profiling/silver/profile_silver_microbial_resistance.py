
"""Profile the Silver microbial resistance dataset."""

import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.storagelevel import StorageLevel


SOURCE_PATH = Path("data/silver/silver_microbial_resistance")
OUTPUT_PATH = Path("data/profiling/silver_microbial_resistance")

CANDIDATE_GRAIN = [
    "culture_order_id",
    "organism",
    "antibiotic",
]

OBSERVATION_GRAIN = [
    *CANDIDATE_GRAIN,
    "resistant_time_to_culturetime",
]

INTERVAL_COLUMN = "resistant_time_to_culturetime"

INTERVAL_CATEGORIES = [
    (30, "0-30 days"),
    (90, "31-90 days"),
    (365, "91-365 days"),
    (1095, "366-1,095 days"),
]

ORGANISM_CORRECTIONS = {
    "CHRYSEOMONAS LUTEOLA": "PSEUDOMONAS LUTEOLA",
    "NORCARDIA WALLACEI": "NOCARDIA WALLACEI",
    "COMOMONAS": "COMAMONAS",
}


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
    """Profile the resistance interval in days."""

    interval_stats = df.agg(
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

    # Boundaries are inclusive.
    interval_category = (
        F.when(
            F.col(INTERVAL_COLUMN).isNull(),
            "Missing",
        )
        .when(
            F.col(INTERVAL_COLUMN) < 0,
            "Invalid negative interval",
        )
        .when(
            F.col(INTERVAL_COLUMN) <= 30,
            "0-30 days",
        )
    )

    for upper_bound, label in INTERVAL_CATEGORIES[1:]:
        interval_category = interval_category.when(
            F.col(INTERVAL_COLUMN) <= upper_bound, label
        )

    interval_category = interval_category.otherwise(
        "More than 1,095 days"
    )

    interval_distribution = [
        {
            "category": row["interval_category"],
            "count": int(row["count"]),
        }
        for row in (
            df.withColumn(
                "interval_category", interval_category
            )
            .groupBy("interval_category")
            .count()
            .orderBy("interval_category")
            .collect()
        )
    ]

    return {
        "column": INTERVAL_COLUMN,
        "unit": "days",
        "summary": interval_summary,
        "most_frequent_values": frequent_intervals,
        "distribution": interval_distribution,
    }


def profile_vocabularies(df: DataFrame) -> dict:
    """Collect distinct organism and antibiotic values."""

    organism_values = [
        row["organism"]
        for row in (
            df.select("organism")
            .distinct()
            .orderBy("organism")
            .collect()
        )
    ]

    antibiotic_values = [
        row["antibiotic"]
        for row in (
            df.select("antibiotic")
            .distinct()
            .orderBy("antibiotic")
            .collect()
        )
    ]

    return {
        "organism": organism_values,
        "antibiotic": antibiotic_values,
    }


def profile_organism_frequency(
    df: DataFrame,
    total_rows: int,
) -> dict:
    """Profile organism frequencies and their magnitude in the dataset."""

    percentage = (
        F.when(
            F.lit(total_rows) > 0,
            F.col("record_count") / F.lit(total_rows) * 100,
        )
        .otherwise(F.lit(0.0))
    )

    organism_counts = (
        df.groupBy("organism")
        .agg(F.count("*").alias("record_count"))
        .withColumn("percentage", percentage)
        .orderBy(F.desc("record_count"))
    )

    organism_frequency = [
        {
            "organism": row["organism"],
            "record_count": int(row["record_count"]),
            "percentage": float(row["percentage"]),
        }
        for row in organism_counts.collect()
    ]

    return {
        "distinct_organisms": len(organism_frequency),
        "organisms": organism_frequency,
    }



def profile_organism_prefixes(
    df: DataFrame,
    total_rows: int,
) -> dict:
    """Profile organism labels with ZZ or ZZZ prefixes."""

    prefix_pattern = r"^(?:ZZZ|ZZ)"

    prefixed = (
        df.filter(F.col("organism").rlike(prefix_pattern))
        .groupBy("organism")
        .agg(F.count("*").alias("record_count"))
        .withColumn(
            "percentage",
            F.round(
                F.col("record_count") / F.lit(total_rows) * 100,
                4,
            ),
        )
        .orderBy(F.desc("record_count"))
    )

    summary = prefixed.agg(
        F.count("*").alias("distinct_labels"),
        F.sum("record_count").alias("affected_rows"),
    ).first()

    labels = [
        {
            "organism": row["organism"],
            "record_count": int(row["record_count"]),
            "percentage": float(row["percentage"]),
        }
        for row in prefixed.collect()
    ]

    return {
        "prefix_pattern": prefix_pattern,
        "distinct_labels": int(summary["distinct_labels"] or 0),
        "affected_rows": int(summary["affected_rows"] or 0),
        "percentage_of_dataset": round(
            (summary["affected_rows"] or 0) / total_rows * 100,
            4,
        ) if total_rows else 0.0,
        "labels": labels,
    }

def profile_organism_corrections(
    df: DataFrame,
    corrections: dict[str, str],
) -> dict:
    """Profile records affected by proposed organism corrections."""

    if not corrections:
        return {
            "correction_count": 0,
            "affected_rows": 0,
            "corrections": [],
        }

    cleaned_organism = F.regexp_replace(
        F.col("organism"),
        r"^(?:ZZZ|ZZ)",
        "",
    )

    correction_counts = (
        df.withColumn("_cleaned_organism", cleaned_organism)
        .groupBy("_cleaned_organism")
        .count()
        .filter(
            F.col("_cleaned_organism").isin(
                list(corrections.keys())
            )
        )
        .collect()
    )

    counts = {
        row["_cleaned_organism"]: int(row["count"])
        for row in correction_counts
    }

    correction_rows = [
        {
            "original": source,
            "standardized": target,
            "record_count": counts.get(source, 0),
        }
        for source, target in corrections.items()
    ]

    return {
        "correction_count": len(corrections),
        "affected_rows": sum(
            item["record_count"]
            for item in correction_rows
        ),
        "corrections": correction_rows,
    }


def profile_standardization_collisions(
    df: DataFrame,
    corrections: dict[str, str],
) -> dict:
    """
    Identify organism labels that converge to the same label after
    prefix removal and controlled organism corrections.

    Prefix removal is applied before correction mappings.
    Original organism labels are preserved in the report.
    """
    original = F.col("organism")

    prefix_cleaned = F.regexp_replace(
        original,
        r"^(?:ZZZ|ZZ)",
        "",
    )

    if corrections:
        correction_map = F.create_map(
            *[
                item
                for source, target in corrections.items()
                for item in (F.lit(source), F.lit(target))
            ]
        )

        standardized = F.coalesce(
            correction_map[prefix_cleaned],
            prefix_cleaned,
        )
    else:
        standardized = prefix_cleaned

    standardized_df = df.select(
        original.alias("original_organism"),
        prefix_cleaned.alias("prefix_cleaned_organism"),
        standardized.alias("standardized_organism"),
    )

    # Identify labels that converge after prefix removal only.
    prefix_collisions = (
        standardized_df
        .groupBy("prefix_cleaned_organism")
        .agg(
            F.count("*").alias("record_count"),
            F.countDistinct("original_organism").alias(
                "original_label_count"
            ),
            F.collect_set("original_organism").alias(
                "original_labels"
            ),
        )
        .filter(F.col("original_label_count") > 1)
        .orderBy(F.desc("record_count"))
    )

    # Identify labels that converge after all standardization steps.
    standardization_collisions = (
        standardized_df
        .groupBy("standardized_organism")
        .agg(
            F.count("*").alias("record_count"),
            F.countDistinct("original_organism").alias(
                "original_label_count"
            ),
            F.collect_set("original_organism").alias(
                "original_labels"
            ),
        )
        .filter(F.col("original_label_count") > 1)
        .orderBy(F.desc("record_count"))
    )

    # Identify collisions introduced by correction mappings.
    correction_collisions = (
        standardized_df
        .groupBy("standardized_organism")
        .agg(
            F.count("*").alias("record_count"),
            F.countDistinct("original_organism").alias(
                "original_label_count"
            ),
            F.collect_set("original_organism").alias(
                "original_labels"
            ),
            F.max(
                F.when(
                    F.col("prefix_cleaned_organism")
                    != F.col("standardized_organism"),
                    1,
                ).otherwise(0)
            ).alias("has_correction"),
        )
        .filter(
            (F.col("has_correction") == 1)
            & (F.col("original_label_count") > 1)
        )
        .orderBy(F.desc("record_count"))
    )

    def collect_collision_results(collision_df: DataFrame) -> list:
        results = []

        for row in collision_df.collect():
            results.append({
                "standardized_organism": row[
                    "standardized_organism"
                ] if "standardized_organism" in row else row[
                    "prefix_cleaned_organism"
                ],
                "record_count": int(
                    row.get("record_count")
                    or row.get("corrected_record_count")
                    or 0
                ),
                "original_label_count": int(
                    row["original_label_count"]
                ),
                "original_labels": sorted(
                    row["original_labels"] or []
                ),
            })

        return results

    return {
        "prefix_removal_collisions": collect_collision_results(
            prefix_collisions
        ),
        "correction_mapping_collisions": collect_collision_results(
            correction_collisions
        ),
        "final_standardization_collisions": collect_collision_results(
            standardization_collisions
        ),
    }


def profile_dataset(spark: SparkSession) -> dict:
    """Generate a profiling report for microbial resistance."""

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

        missing_values = profile_missing_values(df, columns)
        distinct_values = profile_distinct_values(df, columns)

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
            "dataset": "silver_microbial_resistance",
            "source_path": str(SOURCE_PATH),
            "total_rows": total_rows,
            "column_count": len(columns),
            "schema": schema,
            "missing_values": missing_values,
            "distinct_values": distinct_values,
            "identity_counts": {
                key: int(value)
                for key, value in identity_counts.asDict().items()
            },
            "resistance_interval": profile_interval(df),
            "candidate_grain": profile_repeated_groups(
                df, CANDIDATE_GRAIN
            ),
            "observation_grain": profile_repeated_groups(
                df, OBSERVATION_GRAIN
            ),
            "vocabularies": profile_vocabularies(df),
            "organism_frequency": profile_organism_frequency(
                df,
                total_rows,
            ),
            "organism_prefixes": profile_organism_prefixes(
                df,
                total_rows,
            ),
            "organism_corrections": profile_organism_corrections(
                df,
                ORGANISM_CORRECTIONS,
            ),
            "standardization_collisions": profile_standardization_collisions(
                df,
                ORGANISM_CORRECTIONS,
            ),
        }

    finally:
        df.unpersist()




def main():
    """Run profiling and persist the report."""

    OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("SilverMicrobialResistanceProfiling")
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
