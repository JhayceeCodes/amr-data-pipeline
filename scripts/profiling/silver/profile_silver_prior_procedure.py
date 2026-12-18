
"""Profile Silver prior procedure observations and their relationship
with the Silver culture cohort.
"""

import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from amr_pipeline.logging_config import configure_logging
from amr_pipeline.spark import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[3]

PROCEDURE_PATH = PROJECT_ROOT / "data/silver/silver_prior_procedure"
COHORT_PATH = PROJECT_ROOT / "data/silver/silver_culture_cohort"

OUTPUT_PATH = PROJECT_ROOT / "data/profiling/silver_prior_procedure"
REPORT_FILENAME = "profiling_report.json"

JOIN_KEY = ["anon_id", "encounter_id", "culture_order_id"]

PROCEDURE_OBSERVATION_KEY = [
    *JOIN_KEY,
    "procedure_name",
    "days_since_prior_procedure",
]

CULTURE_OBSERVATION_KEY = [
    *JOIN_KEY,
    "culture_time",
    "care_setting",
    "culture_type",
    "was_positive",
    "organism",
    "antibiotic",
    "susceptibility",
]

PROCEDURE_REQUIRED_COLUMNS = set(PROCEDURE_OBSERVATION_KEY) | {"culture_time"}
COHORT_REQUIRED_COLUMNS = set(CULTURE_OBSERVATION_KEY)

logger = logging.getLogger(__name__)


def validate_columns(
    df: DataFrame,
    required: set[str],
    dataset_name: str,
) -> None:
    """Raise a useful error when required columns are absent."""
    missing = sorted(required - set(df.columns))
    if missing:
        raise ValueError(f"{dataset_name} is missing columns: {missing}")


def count_distinct(df: DataFrame, columns: list[str]) -> int:
    """Count distinct combinations of columns."""
    return df.select(*columns).distinct().count()


def valid_key_rows(df: DataFrame) -> DataFrame:
    """Keep rows whose complete composite linkage key is non-null."""
    condition = F.lit(True)
    for column in JOIN_KEY:
        condition = condition & F.col(column).isNotNull()
    return df.filter(condition)


def integer(value: Any) -> int:
    """Convert Spark aggregate values to JSON-safe Python integers."""
    return int(value or 0)


def profile_key_mapping(df: DataFrame, dataset_name: str) -> dict:
    """Check whether culture_order_id maps to one patient and encounter."""
    logger.info("Checking culture_order_id mappings in %s.", dataset_name)

    by_order = (
        df.filter(F.col("culture_order_id").isNotNull())
        .groupBy("culture_order_id")
        .agg(
            F.countDistinct("anon_id").alias("distinct_patients"),
            F.countDistinct("encounter_id").alias("distinct_encounters"),
        )
    )

    summary = by_order.agg(
        F.count("*").alias("orders_with_id"),
        F.sum(
            F.when(F.col("distinct_patients") > 1, 1).otherwise(0)
        ).alias("orders_with_multiple_patients"),
        F.sum(
            F.when(F.col("distinct_encounters") > 1, 1).otherwise(0)
        ).alias("orders_with_multiple_encounters"),
    ).first()

    patient_anomalies = (
        by_order.filter(F.col("distinct_patients") > 1)
        .orderBy(F.desc("distinct_patients"))
        .limit(20)
        .collect()
    )
    encounter_anomalies = (
        by_order.filter(F.col("distinct_encounters") > 1)
        .orderBy(F.desc("distinct_encounters"))
        .limit(20)
        .collect()
    )

    return {
        "orders_with_non_null_culture_order_id": integer(summary["orders_with_id"]),
        "orders_mapping_to_multiple_patients": integer(
            summary["orders_with_multiple_patients"]
        ),
        "orders_mapping_to_multiple_encounters": integer(
            summary["orders_with_multiple_encounters"]
        ),
        "sample_multiple_patient_orders": [
            {
                "culture_order_id": row["culture_order_id"],
                "distinct_patients": integer(row["distinct_patients"]),
                "distinct_encounters": integer(row["distinct_encounters"]),
            }
            for row in patient_anomalies
        ],
        "sample_multiple_encounter_orders": [
            {
                "culture_order_id": row["culture_order_id"],
                "distinct_patients": integer(row["distinct_patients"]),
                "distinct_encounters": integer(row["distinct_encounters"]),
            }
            for row in encounter_anomalies
        ],
    }


def profile_procedure_source(df: DataFrame) -> dict:
    """Profile procedure completeness, exact duplicates, and intervals."""
    logger.info("Profiling prior procedure source.")

    total_rows = df.count()
    distinct_source_rows = count_distinct(df, df.columns)

    null_summary = df.agg(
        *[
            F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias(column)
            for column in df.columns
        ]
    ).first().asDict()

    null_counts = {
        column: integer(count) for column, count in null_summary.items()
    }

    interval_distribution = {
        str(row["days_since_prior_procedure"]): integer(row["count"])
        for row in (
            df.groupBy("days_since_prior_procedure")
            .count()
            .orderBy("days_since_prior_procedure")
            .collect()
        )
    }

    procedure_name_distribution = {
        str(row["procedure_name"]): integer(row["count"])
        for row in (
            df.groupBy("procedure_name")
            .count()
            .orderBy(F.desc("count"))
            .collect()
        )
    }

    valid_procedures = valid_key_rows(df)
    procedure_observations = valid_procedures.select(
        *PROCEDURE_OBSERVATION_KEY
    ).distinct()

    procedure_counts = (
        procedure_observations.groupBy(*JOIN_KEY)
        .agg(F.count("*").alias("procedure_count"))
    )

    multiplicity_rows = (
        procedure_counts.groupBy("procedure_count")
        .agg(F.count("*").alias("order_count"))
        .orderBy("procedure_count")
        .collect()
    )

    order_summary = procedure_counts.agg(
        F.count("*").alias("distinct_orders"),
        F.max("procedure_count").alias("maximum_procedures"),
        F.avg("procedure_count").alias("average_procedures"),
        F.sum(
            F.when(F.col("procedure_count") > 1, 1).otherwise(0)
        ).alias("orders_with_multiple_procedures"),
    ).first()

    interval_summary = df.agg(
        F.min("days_since_prior_procedure").alias("minimum"),
        F.expr("percentile_approx(days_since_prior_procedure, 0.25)").alias("p25"),
        F.expr("percentile_approx(days_since_prior_procedure, 0.50)").alias("median"),
        F.expr("percentile_approx(days_since_prior_procedure, 0.75)").alias("p75"),
        F.expr("percentile_approx(days_since_prior_procedure, 0.95)").alias("p95"),
        F.expr("percentile_approx(days_since_prior_procedure, 0.99)").alias("p99"),
        F.max("days_since_prior_procedure").alias("maximum"),
        F.sum(
            F.when(F.col("days_since_prior_procedure").isNull(), 1).otherwise(0)
        ).alias("missing"),
        F.sum(
            F.when(F.col("days_since_prior_procedure") < 0, 1).otherwise(0)
        ).alias("negative"),
        F.sum(
            F.when(F.col("days_since_prior_procedure") == 0, 1).otherwise(0)
        ).alias("zero"),
        F.sum(
            F.when(F.col("days_since_prior_procedure") > 0, 1).otherwise(0)
        ).alias("positive"),
    ).first()

    return {
        "total_rows": total_rows,
        "distinct_source_rows": distinct_source_rows,
        "exact_duplicate_rows": total_rows - distinct_source_rows,
        "distinct_procedure_observations": procedure_observations.count(),
        "null_counts": null_counts,
        "procedure_name_distribution": procedure_name_distribution,
        "interval_distribution": interval_distribution,
        "interval_summary": {
            "minimum_days": interval_summary["minimum"],
            "p25_days": interval_summary["p25"],
            "median_days": interval_summary["median"],
            "p75_days": interval_summary["p75"],
            "p95_days": interval_summary["p95"],
            "p99_days": interval_summary["p99"],
            "maximum_days": interval_summary["maximum"],
            "missing_rows": integer(interval_summary["missing"]),
            "negative_rows": integer(interval_summary["negative"]),
            "zero_rows": integer(interval_summary["zero"]),
            "positive_rows": integer(interval_summary["positive"]),
        },
        "procedure_order_relationship": {
            "distinct_orders": integer(order_summary["distinct_orders"]),
            "maximum_procedures_per_order": integer(
                order_summary["maximum_procedures"]
            ),
            "average_procedures_per_order": float(
                order_summary["average_procedures"] or 0
            ),
            "orders_with_multiple_procedures": integer(
                order_summary["orders_with_multiple_procedures"]
            ),
            "procedure_count_distribution": {
                str(row["procedure_count"]): integer(row["order_count"])
                for row in multiplicity_rows
            },
        },
        "key_mapping": profile_key_mapping(df, "silver_prior_procedure"),
    }


def count_observations_per_order(
    df: DataFrame,
    observation_key: list[str],
    count_name: str,
) -> DataFrame:
    """Count distinct source observations per composite culture-order key."""
    return (
        valid_key_rows(df)
        .select(*observation_key)
        .distinct()
        .groupBy(*JOIN_KEY)
        .agg(F.count("*").alias(count_name))
    )


def profile_cross_dataset_key_consistency(
    procedure_df: DataFrame,
    cohort_df: DataFrame,
) -> dict:
    """Compare patient/encounter mappings for shared culture_order_id values."""
    procedure_ids = (
        procedure_df.filter(F.col("culture_order_id").isNotNull())
        .select("culture_order_id", "anon_id", "encounter_id")
        .distinct()
        .withColumnRenamed("anon_id", "procedure_anon_id")
        .withColumnRenamed("encounter_id", "procedure_encounter_id")
    )
    cohort_ids = (
        cohort_df.filter(F.col("culture_order_id").isNotNull())
        .select("culture_order_id", "anon_id", "encounter_id")
        .distinct()
        .withColumnRenamed("anon_id", "cohort_anon_id")
        .withColumnRenamed("encounter_id", "cohort_encounter_id")
    )

    joined = procedure_ids.join(cohort_ids, "culture_order_id", "inner")

    comparisons = joined.withColumn(
        "mapping_matches",
        F.col("procedure_anon_id").eqNullSafe(F.col("cohort_anon_id"))
        & F.col("procedure_encounter_id").eqNullSafe(
            F.col("cohort_encounter_id")
        ),
    )

    summary = comparisons.agg(
        F.countDistinct("culture_order_id").alias("shared_order_ids"),
        F.countDistinct(
            F.when(~F.col("mapping_matches"), F.col("culture_order_id"))
        ).alias("inconsistent_order_ids"),
    ).first()

    samples = (
        comparisons.filter(~F.col("mapping_matches"))
        .select(
            "culture_order_id",
            "procedure_anon_id",
            "cohort_anon_id",
            "procedure_encounter_id",
            "cohort_encounter_id",
        )
        .limit(20)
        .collect()
    )

    return {
        "shared_culture_order_ids": integer(summary["shared_order_ids"]),
        "order_ids_with_patient_or_encounter_mismatch": integer(
            summary["inconsistent_order_ids"]
        ),
        "sample_inconsistent_mappings": [
            row.asDict(recursive=True) for row in samples
        ],
    }


def profile_relationship(
    procedure_df: DataFrame,
    cohort_df: DataFrame,
) -> dict:
    """Profile cohort-to-procedure coverage and left-join multiplicity."""
    logger.info("Profiling cohort-centred procedure relationships.")

    procedure_keys = valid_key_rows(procedure_df).select(*JOIN_KEY).distinct()
    cohort_keys = valid_key_rows(cohort_df).select(*JOIN_KEY).distinct()

    procedure_order_count = procedure_keys.count()
    cohort_order_count = cohort_keys.count()

    # Cohort LEFT JOIN procedure coverage at the culture-order grain.
    cohort_order_coverage = cohort_keys.join(
        procedure_keys.withColumn("has_procedure", F.lit(True)),
        on=JOIN_KEY,
        how="left",
    )

    coverage_summary = cohort_order_coverage.agg(
        F.count("*").alias("cohort_orders"),
        F.sum(
            F.when(F.col("has_procedure"), 1).otherwise(0)
        ).alias("cohort_orders_with_procedures"),
        F.sum(
            F.when(F.col("has_procedure").isNull(), 1).otherwise(0)
        ).alias("cohort_orders_without_procedures"),
    ).first()

    procedure_only_orders = procedure_keys.join(
        cohort_keys, on=JOIN_KEY, how="left_anti"
    ).count()

    procedure_counts = count_observations_per_order(
        procedure_df,
        PROCEDURE_OBSERVATION_KEY,
        "procedure_observations",
    )
    all_culture_counts = count_observations_per_order(
        cohort_df,
        CULTURE_OBSERVATION_KEY,
        "culture_observations",
    )

    eligible_cultures = cohort_df.filter(
        (F.col("was_positive") == F.lit(True))
        & F.col("organism").isNotNull()
        & F.col("antibiotic").isNotNull()
        & F.col("susceptibility").isNotNull()
    )
    eligible_culture_counts = count_observations_per_order(
        eligible_cultures,
        CULTURE_OBSERVATION_KEY,
        "eligible_susceptibility_observations",
    )

    all_order_multiplicity = all_culture_counts.join(
        procedure_counts, on=JOIN_KEY, how="left"
    ).fillna({"procedure_observations": 0})

    eligible_order_multiplicity = eligible_culture_counts.join(
        procedure_counts, on=JOIN_KEY, how="left"
    ).fillna({"procedure_observations": 0})

    def multiplicity_summary(
        df: DataFrame,
        culture_count_column: str,
    ) -> dict:
        summary = df.agg(
            F.count("*").alias("culture_orders"),
            F.sum(
                F.when(F.col("procedure_observations") > 0, 1).otherwise(0)
            ).alias("orders_with_procedures"),
            F.sum(
                F.when(F.col("procedure_observations") == 0, 1).otherwise(0)
            ).alias("orders_without_procedures"),
            F.sum(
                F.col(culture_count_column)
                * F.greatest(F.col("procedure_observations"), F.lit(1))
            ).alias("left_join_rows"),
            F.sum(
                F.when(
                    F.col("procedure_observations") > 0,
                    F.col(culture_count_column)
                    * F.col("procedure_observations"),
                ).otherwise(0)
            ).alias("matched_pair_rows"),
            F.sum(F.col(culture_count_column)).alias("input_culture_observations"),
            F.max("procedure_observations").alias("maximum_procedures"),
            F.max(culture_count_column).alias("maximum_cultures"),
        ).first()

        return {
            "culture_orders": integer(summary["culture_orders"]),
            "orders_with_procedures": integer(summary["orders_with_procedures"]),
            "orders_without_procedures": integer(summary["orders_without_procedures"]),
            "input_culture_observations": integer(
                summary["input_culture_observations"]
            ),
            "matched_procedure_culture_pair_rows": integer(
                summary["matched_pair_rows"]
            ),
            "estimated_left_join_rows": integer(summary["left_join_rows"]),
            "maximum_procedures_per_order": integer(
                summary["maximum_procedures"]
            ),
            "maximum_culture_observations_per_order": integer(
                summary["maximum_cultures"]
            ),
        }

    return {
        "join_key": JOIN_KEY,
        "cohort_left_procedure_order_coverage": {
            "cohort_orders": integer(coverage_summary["cohort_orders"]),
            "cohort_orders_with_procedures": integer(
                coverage_summary["cohort_orders_with_procedures"]
            ),
            "cohort_orders_without_procedures": integer(
                coverage_summary["cohort_orders_without_procedures"]
            ),
            "procedure_orders": procedure_order_count,
            "procedure_orders_without_cohort": procedure_only_orders,
        },
        "all_culture_observation_multiplicity": multiplicity_summary(
            all_order_multiplicity, "culture_observations"
        ),
        "eligible_susceptibility_observation_multiplicity": multiplicity_summary(
            eligible_order_multiplicity,
            "eligible_susceptibility_observations",
        ),
        "key_consistency_across_datasets": profile_cross_dataset_key_consistency(
            procedure_df, cohort_df
        ),
    }


def profile_timestamp_consistency(
    procedure_df: DataFrame,
    cohort_df: DataFrame,
) -> dict:
    """Check whether each order has one consistent culture timestamp."""
    procedure_times = (
        valid_key_rows(procedure_df)
        .groupBy(*JOIN_KEY)
        .agg(F.countDistinct("culture_time").alias("distinct_timestamps"))
    )
    cohort_times = (
        valid_key_rows(cohort_df)
        .groupBy(*JOIN_KEY)
        .agg(F.countDistinct("culture_time").alias("distinct_timestamps"))
    )

    procedure_summary = procedure_times.agg(
        F.count("*").alias("orders"),
        F.sum(
            F.when(F.col("distinct_timestamps") > 1, 1).otherwise(0)
        ).alias("orders_with_multiple_timestamps"),
    ).first()
    cohort_summary = cohort_times.agg(
        F.count("*").alias("orders"),
        F.sum(
            F.when(F.col("distinct_timestamps") > 1, 1).otherwise(0)
        ).alias("orders_with_multiple_timestamps"),
    ).first()

    procedure_time_values = procedure_df.select(
        *JOIN_KEY, "culture_time"
    ).distinct().withColumnRenamed(
        "culture_time", "procedure_culture_time"
    )
    cohort_time_values = cohort_df.select(
        *JOIN_KEY, "culture_time"
    ).distinct().withColumnRenamed(
        "culture_time", "cohort_culture_time"
    )

    shared_times = procedure_time_values.join(
        cohort_time_values, on=JOIN_KEY, how="inner"
    )
    mismatched = shared_times.filter(
        ~F.col("procedure_culture_time").eqNullSafe(
            F.col("cohort_culture_time")
        )
    )

    return {
        "procedure_orders": integer(procedure_summary["orders"]),
        "procedure_orders_with_multiple_timestamps": integer(
            procedure_summary["orders_with_multiple_timestamps"]
        ),
        "cohort_orders": integer(cohort_summary["orders"]),
        "cohort_orders_with_multiple_timestamps": integer(
            cohort_summary["orders_with_multiple_timestamps"]
        ),
        "shared_order_timestamp_mismatches": mismatched.select(
            *JOIN_KEY
        ).distinct().count(),
    }



def profile_susceptibility_eligibility_relationship(
    procedure_df: DataFrame,
    cohort_df: DataFrame,
) -> dict:
    """Profile procedure relationships for eligible and ineligible
    susceptibility observations.
    """

    logger.info(
        "Profiling susceptibility eligibility and procedure relationships."
    )

    # Restrict both datasets to records with complete join keys.
    valid_procedures = procedure_df.filter(
        F.expr(
            " AND ".join(
                f"`{column}` IS NOT NULL"
                for column in JOIN_KEY
            )
        )
    )

    valid_cohort = cohort_df.filter(
        F.expr(
            " AND ".join(
                f"`{column}` IS NOT NULL"
                for column in JOIN_KEY
            )
        )
    )

    # Count distinct procedure observations per culture order.
    procedure_counts = count_observations_per_order(
        valid_procedures,
        PROCEDURE_OBSERVATION_KEY,
        "procedure_count",
    )

    # Define susceptibility eligibility.
    eligibility_condition = F.coalesce(
        (F.col("was_positive") == True)
        & F.col("organism").isNotNull()
        & F.col("antibiotic").isNotNull()
        & F.col("susceptibility").isNotNull(),
        F.lit(False),
    )

    eligible_cultures = valid_cohort.filter(
        eligibility_condition
    )

    ineligible_cultures = valid_cohort.filter(
        ~eligibility_condition
    )

    def summarize_eligibility(
        culture_df: DataFrame,
        category: str,
    ) -> dict:
        """Summarize procedure coverage for one eligibility category."""

        culture_counts = count_observations_per_order(
            culture_df,
            CULTURE_OBSERVATION_KEY,
            "culture_count",
        )

        # Attach procedure counts without multiplying observations.
        order_profile = (
            culture_counts
            .join(
                procedure_counts,
                on=JOIN_KEY,
                how="left",
            )
            .fillna(
                {
                    "procedure_count": 0,
                }
            )
        )

        summary = order_profile.agg(
            F.sum("culture_count").alias(
                "culture_observations"
            ),

            F.count("*").alias(
                "culture_orders"
            ),

            F.sum(
                F.when(
                    F.col("procedure_count") > 0,
                    1,
                ).otherwise(0)
            ).alias(
                "orders_with_procedures"
            ),

            F.sum(
                F.when(
                    F.col("procedure_count") == 0,
                    1,
                ).otherwise(0)
            ).alias(
                "orders_without_procedures"
            ),

            F.sum(
                F.when(
                    F.col("procedure_count") > 0,
                    F.col("culture_count"),
                ).otherwise(0)
            ).alias(
                "culture_observations_with_procedures"
            ),

            F.sum(
                F.when(
                    F.col("procedure_count") == 0,
                    F.col("culture_count"),
                ).otherwise(0)
            ).alias(
                "culture_observations_without_procedures"
            ),

            F.sum(
                F.col("culture_count")
                * F.col("procedure_count")
            ).alias(
                "potential_procedure_culture_pairs"
            ),
        ).first()

        return {
            "culture_observations": int(
                summary["culture_observations"] or 0
            ),
            "culture_orders": int(
                summary["culture_orders"] or 0
            ),
            "orders_with_procedures": int(
                summary["orders_with_procedures"] or 0
            ),
            "orders_without_procedures": int(
                summary["orders_without_procedures"] or 0
            ),
            "culture_observations_with_procedures": int(
                summary["culture_observations_with_procedures"] or 0
            ),
            "culture_observations_without_procedures": int(
                summary["culture_observations_without_procedures"] or 0
            ),
            "potential_procedure_culture_pairs": int(
                summary["potential_procedure_culture_pairs"] or 0
            ),
        }

    return {
        "eligibility_criteria": {
            "was_positive": True,
            "organism": "not_null",
            "antibiotic": "not_null",
            "susceptibility": "not_null",
        },
        "eligible": summarize_eligibility(
            eligible_cultures,
            "eligible",
        ),
        "ineligible": summarize_eligibility(
            ineligible_cultures,
            "ineligible",
        ),
    }



def validate_paths() -> None:
    """Ensure both Silver source paths exist."""
    missing = [
        f"{name}: {path}"
        for name, path in (
            ("Silver prior procedure", PROCEDURE_PATH),
            ("Silver culture cohort", COHORT_PATH),
        )
        if not path.exists()
    ]
    if missing:
        raise FileNotFoundError("Missing datasets:\n" + "\n".join(missing))


def write_report(report: dict) -> Path:
    """Write the report atomically to avoid leaving a partial JSON file."""
    OUTPUT_PATH.mkdir(parents=True, exist_ok=True)
    report_path = OUTPUT_PATH / REPORT_FILENAME
    temporary_path = OUTPUT_PATH / "profiling_report.tmp"

    try:
        temporary_path.write_text(
            json.dumps(report, indent=4, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
        temporary_path.replace(report_path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise

    return report_path


def profile_dataset(spark: SparkSession) -> dict:
    """Read sources, validate schemas, and generate the complete profile."""
    validate_paths()
    logger.info("Reading Silver datasets.")

    procedure_df = spark.read.parquet(str(PROCEDURE_PATH))
    cohort_df = spark.read.parquet(str(COHORT_PATH))

    validate_columns(
        procedure_df,
        PROCEDURE_REQUIRED_COLUMNS,
        "Silver prior procedure",
    )
    validate_columns(
        cohort_df,
        COHORT_REQUIRED_COLUMNS,
        "Silver culture cohort",
    )

    eligibility_relationship_profile = (
        profile_susceptibility_eligibility_relationship(
            procedure_df,
            cohort_df,
        )
    )

    return {
        "dataset": "silver_prior_procedure",
        "profiled_at_utc": datetime.now(UTC).isoformat(),
        "source_paths": {
            "prior_procedure": str(PROCEDURE_PATH),
            "culture_cohort": str(COHORT_PATH),
        },
        "procedure_profile": profile_procedure_source(procedure_df),
        "procedure_culture_relationship": profile_relationship(
            procedure_df, cohort_df
        ),
        "susceptibility_eligibility_relationship": (
            eligibility_relationship_profile
        ),
        "timestamp_consistency": profile_timestamp_consistency(
            procedure_df, cohort_df
        ),
    }


def main() -> None:
    """Run profiling and persist the JSON report."""
    configure_logging()
    spark = create_spark_session(
        app_name="Silver Prior Procedure Profiling"
    )

    try:
        report = profile_dataset(spark)
        report_path = write_report(report)
        logger.info("Profiling completed: %s", report_path)
        print(json.dumps(report, indent=4, ensure_ascii=False, default=str))
    finally:
        try:
            spark.stop()
        except Exception:
            logger.exception("Failed to stop Spark session cleanly.")


if __name__ == "__main__":
    main()
