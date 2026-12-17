
"""Profile Silver prior procedure observations and their relationship
with the Silver culture cohort.
"""

import json
import logging

from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from amr_pipeline.spark import create_spark_session
from amr_pipeline.logging_config import configure_logging


PROJECT_ROOT = Path(__file__).resolve().parents[3]

PROCEDURE_PATH = (
    PROJECT_ROOT / "data/silver/silver_prior_procedure"
)

COHORT_PATH = (
    PROJECT_ROOT / "data/silver/silver_culture_cohort"
)

OUTPUT_PATH = (
    PROJECT_ROOT
    / "data/profiling"
    / "silver_prior_procedure"
)

REPORT_FILENAME = "profiling_report.json"

JOIN_KEY = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
]

# Procedure observation identity.
# culture_time is retained as culture context, rather than part
# of the procedure observation identity.
PROCEDURE_KEY = [
    *JOIN_KEY,
    "procedure_name",
    "days_since_prior_procedure",
]

# Composite culture observation identity.
CULTURE_KEY = [
    *JOIN_KEY,
    "culture_time",
    "care_setting",
    "culture_type",
    "was_positive",
    "organism",
    "antibiotic",
    "susceptibility",
]

PROCEDURE_COLUMNS = {
    *PROCEDURE_KEY,
    "culture_time",
}

COHORT_COLUMNS = set(CULTURE_KEY)

logger = logging.getLogger(__name__)



def validate_columns(
    df: DataFrame,
    required: set[str],
    dataset_name: str,
) -> None:
    """Validate required dataset columns."""

    missing = sorted(required - set(df.columns))

    if missing:
        raise ValueError(
            f"{dataset_name} is missing columns: {missing}"
        )


def count_distinct(
    df: DataFrame,
    columns: list[str],
) -> int:
    """Count distinct combinations of columns."""

    return df.select(*columns).distinct().count()


def profile_procedure_source(df: DataFrame) -> dict:
    """Profile completeness, duplicates, and procedure intervals."""

    logger.info("Profiling prior procedure source.")

    total_rows = df.count()

    # Exact duplicates across every source column.
    distinct_source_rows = count_distinct(
        df,
        df.columns,
    )

    duplicate_rows = total_rows - distinct_source_rows

    # Missing-value counts.
    null_summary = df.agg(
        *[
            F.sum(
                F.when(F.col(column).isNull(), 1).otherwise(0)
            ).alias(column)
            for column in df.columns
        ]
    ).first().asDict()

    null_counts = {
        column: int(count or 0)
        for column, count in null_summary.items()
    }

    # Procedure observations with complete linkage keys.
    valid_key_df = df.filter(
        F.expr(
            " AND ".join(
                f"`{column}` IS NOT NULL"
                for column in JOIN_KEY
            )
        )
    )

    # Distinct procedure observations.
    distinct_procedures = count_distinct(
        valid_key_df,
        PROCEDURE_KEY,
    )

    # Interval distribution, including NULL.
    interval_distribution = {
        str(row["days_since_prior_procedure"]): int(row["count"])
        for row in (
            df.groupBy("days_since_prior_procedure")
            .count()
            .collect()
        )
    }

    # Procedure name distribution.
    procedure_name_distribution = {
        str(row["procedure_name"]): int(row["count"])
        for row in (
            df.groupBy("procedure_name")
            .count()
            .orderBy(F.desc("count"))
            .collect()
        )
    }

    # Distinct procedure observations per culture order.
    procedure_counts = (
        valid_key_df
        .select(*PROCEDURE_KEY)
        .distinct()
        .groupBy(*JOIN_KEY)
        .agg(
            F.count("*").alias("procedure_count")
        )
    )

    procedure_multiplicity = (
        procedure_counts
        .groupBy("procedure_count")
        .agg(F.count("*").alias("order_count"))
        .collect()
    )

    multiplicity_distribution = {
        str(row["procedure_count"]): int(row["order_count"])
        for row in sorted(
            procedure_multiplicity,
            key=lambda item: item["procedure_count"],
        )
    }

    procedure_order_summary = procedure_counts.agg(
        F.count("*").alias("distinct_orders"),
        F.max("procedure_count").alias("maximum_procedures"),
        F.avg("procedure_count").alias("average_procedures"),
        F.sum(
            F.when(
                F.col("procedure_count") > 1,
                1,
            ).otherwise(0)
        ).alias("orders_with_multiple_procedures"),
    ).first()

    return {
        "total_rows": total_rows,
        "distinct_source_rows": distinct_source_rows,
        "exact_duplicate_rows": duplicate_rows,
        "distinct_procedure_observations": distinct_procedures,
        "null_counts": null_counts,
        "interval_distribution": interval_distribution,
        "procedure_name_distribution": procedure_name_distribution,
        "procedure_order_relationship": {
            "distinct_orders": int(
                procedure_order_summary["distinct_orders"] or 0
            ),
            "maximum_procedures_per_order": int(
                procedure_order_summary["maximum_procedures"] or 0
            ),
            "average_procedures_per_order": float(
                procedure_order_summary["average_procedures"] or 0
            ),
            "orders_with_multiple_procedures": int(
                procedure_order_summary[
                    "orders_with_multiple_procedures"
                ] or 0
            ),
            "procedure_count_distribution": multiplicity_distribution,
        },
    }


def count_observations_per_order(
    df: DataFrame,
    observation_key: list[str],
    count_name: str,
) -> DataFrame:
    """Count distinct observations per culture order."""

    return (
        df.select(*observation_key)
        .distinct()
        .groupBy(*JOIN_KEY)
        .agg(F.count("*").alias(count_name))
    )


def profile_relationship(
    procedure_df: DataFrame,
    cohort_df: DataFrame,
) -> dict:
    """Profile procedure and culture relationships by culture order."""

    logger.info("Profiling procedure-culture relationships.")

    # Null linkage keys cannot participate in an ordinary Spark join.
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

    procedure_counts = count_observations_per_order(
        valid_procedures,
        PROCEDURE_KEY,
        "procedure_count",
    )

    culture_counts = count_observations_per_order(
        valid_cohort,
        CULTURE_KEY,
        "culture_count",
    )

    # Order-level coverage.
    relationship = (
        procedure_counts
        .join(culture_counts, JOIN_KEY, "full_outer")
        .fillna(
            {
                "procedure_count": 0,
                "culture_count": 0,
            }
        )
    )

    summary = relationship.agg(
        F.count("*").alias("orders_in_union"),

        F.sum(
            F.when(
                F.col("procedure_count") > 0,
                1,
            ).otherwise(0)
        ).alias("orders_with_procedures"),

        F.sum(
            F.when(
                F.col("culture_count") > 0,
                1,
            ).otherwise(0)
        ).alias("orders_with_cultures"),

        F.sum(
            F.when(
                (F.col("procedure_count") > 0)
                & (F.col("culture_count") > 0),
                1,
            ).otherwise(0)
        ).alias("shared_orders"),

        F.sum(
            F.when(
                (F.col("procedure_count") > 0)
                & (F.col("culture_count") == 0),
                1,
            ).otherwise(0)
        ).alias("procedure_only_orders"),

        F.sum(
            F.when(
                (F.col("procedure_count") == 0)
                & (F.col("culture_count") > 0),
                1,
            ).otherwise(0)
        ).alias("culture_only_orders"),

        F.sum(
            F.when(
                (F.col("procedure_count") > 0)
                & (F.col("culture_count") > 0),
                F.col("procedure_count") * F.col("culture_count"),
            ).otherwise(0)
        ).alias("expected_procedure_culture_pairs"),
    ).first()

    # Relationship distribution among shared orders.
    shared_relationship = (
        relationship
        .filter(
            (F.col("procedure_count") > 0)
            & (F.col("culture_count") > 0)
        )
        .groupBy("procedure_count", "culture_count")
        .agg(F.count("*").alias("order_count"))
        .collect()
    )

    relationship_distribution = [
        {
            "procedures_per_order": int(row["procedure_count"]),
            "cultures_per_order": int(row["culture_count"]),
            "order_count": int(row["order_count"]),
            "expected_pairs_per_order": (
                int(row["procedure_count"])
                * int(row["culture_count"])
            ),
        }
        for row in shared_relationship
    ]

    return {
        "orders_in_union": int(summary["orders_in_union"] or 0),
        "orders_with_procedures": int(
            summary["orders_with_procedures"] or 0
        ),
        "orders_with_cultures": int(
            summary["orders_with_cultures"] or 0
        ),
        "shared_orders": int(summary["shared_orders"] or 0),
        "procedure_only_orders": int(
            summary["procedure_only_orders"] or 0
        ),
        "culture_only_orders": int(
            summary["culture_only_orders"] or 0
        ),
        "expected_procedure_culture_pairs": int(
            summary["expected_procedure_culture_pairs"] or 0
        ),
        "relationship_distribution": relationship_distribution,
    }


def validate_paths() -> None:
    """Validate source dataset paths."""

    paths = {
        "Silver prior procedure": PROCEDURE_PATH,
        "Silver culture cohort": COHORT_PATH,
    }

    missing = [
        f"{name}: {path}"
        for name, path in paths.items()
        if not path.exists()
    ]

    if missing:
        raise FileNotFoundError(
            "Missing datasets:\n" + "\n".join(missing)
        )


def write_report(report: dict) -> Path:
    """Write profiling report atomically."""

    OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

    report_path = OUTPUT_PATH / REPORT_FILENAME
    temporary_path = OUTPUT_PATH / "profiling_report.tmp"

    try:
        temporary_path.write_text(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        temporary_path.replace(report_path)

    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise

    return report_path


def profile_dataset(spark: SparkSession) -> dict:
    """Run prior procedure and relationship profiling."""

    validate_paths()

    logger.info("Reading Silver datasets.")

    procedure_df = spark.read.parquet(str(PROCEDURE_PATH))
    cohort_df = spark.read.parquet(str(COHORT_PATH))

    validate_columns(
        procedure_df,
        PROCEDURE_COLUMNS,
        "Silver prior procedure",
    )

    validate_columns(
        cohort_df,
        COHORT_COLUMNS,
        "Silver culture cohort",
    )

    procedure_profile = profile_procedure_source(
        procedure_df
    )

    relationship_profile = profile_relationship(
        procedure_df,
        cohort_df,
    )

    return {
        "dataset": "silver_prior_procedure",
        "profiled_at_utc": datetime.now(UTC).isoformat(),
        "source_paths": {
            "prior_procedure": str(PROCEDURE_PATH),
            "culture_cohort": str(COHORT_PATH),
        },
        "procedure_profile": procedure_profile,
        "procedure_culture_relationship": relationship_profile,
    }


def main() -> None:
    """Run profiling and persist the report."""

    configure_logging()

    spark = create_spark_session(
        app_name="Silver Prior Procedure Profiling"
    )

    try:
        report = profile_dataset(spark)

        report_path = write_report(report)

        logger.info("Profiling completed: %s", report_path)

        print(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
            )
        )

    finally:
        try:
            spark.stop()
        except Exception:
            logger.exception(
                "Failed to stop Spark session cleanly."
            )


if __name__ == "__main__":
    main()
