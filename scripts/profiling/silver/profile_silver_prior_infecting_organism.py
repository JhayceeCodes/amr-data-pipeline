
"""Profile Silver prior infection and culture susceptibility datasets."""

import json
import logging

from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


# ============================================================
# PART 1: CONFIGURATION AND DATASET LOADING
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[3]

COHORT_PATH = (
    PROJECT_ROOT / "data/silver/silver_culture_cohort"
)

PRIOR_INFECTION_PATH = (
    PROJECT_ROOT / "data/silver/silver_prior_infecting_organism"
)

REPORT_DIR = (
    PROJECT_ROOT / "data/profiling/silver_prior_infecting_organism"
)

JOIN_KEY = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
]



logger = logging.getLogger(__name__)


def configure_logging() -> None:
    """Configure profiling logs."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )


def validate_required_columns(
    df: DataFrame,
    required_columns: list[str],
    df_name: str,
) -> None:
    """Validate required DataFrame columns."""
    missing_columns = set(required_columns) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"{df_name} is missing required columns: "
            f"{sorted(missing_columns)}"
        )


def load_datasets(
    spark: SparkSession,
) -> tuple[DataFrame, DataFrame]:
    """Load the Silver datasets."""
    for source_path in (
        COHORT_PATH,
        PRIOR_INFECTION_PATH,
    ):
        if not source_path.exists():
            raise FileNotFoundError(
                f"Silver dataset does not exist: {source_path}"
            )

    cohort_df = spark.read.parquet(str(COHORT_PATH))

    prior_infection_df = spark.read.parquet(
        str(PRIOR_INFECTION_PATH)
    )

    validate_required_columns(
        cohort_df,
        JOIN_KEY
        + [
            "was_positive",
            "organism",
            "antibiotic",
            "susceptibility",
            "culture_type",
            "care_setting",
        ],
        "cohort_df",
    )

    validate_required_columns(
        prior_infection_df,
        JOIN_KEY
        + [
            "culture_time",
            "prior_organism",
            "days_since_prior_infection",
        ],
        "prior_infection_df",
    )

    return cohort_df, prior_infection_df


def get_eligibility_condition():
    """Return the culture susceptibility eligibility condition."""
    return (
        (F.col("was_positive") == F.lit(True))
        & F.col("organism").isNotNull()
        & F.col("antibiotic").isNotNull()
        & F.col("susceptibility").isNotNull()
    )

# ============================================================
# PART 2: BASIC DATASET PROFILING
# ============================================================

def count_exact_duplicates(
    df: DataFrame,
) -> tuple[int, int, int]:
    """Return input, distinct and exact duplicate row counts."""
    input_rows = df.count()
    distinct_rows = df.dropDuplicates().count()

    return (
        input_rows,
        distinct_rows,
        input_rows - distinct_rows,
    )


def get_null_counts(
    df: DataFrame,
    columns: list[str],
) -> dict:
    """Calculate null counts for selected columns."""
    expressions = [
        F.sum(
            F.when(
                F.col(column).isNull(),
                1,
            ).otherwise(0)
        ).alias(column)
        for column in columns
    ]

    result = df.agg(*expressions).first().asDict()

    return {
        column: int(result[column] or 0)
        for column in columns
    }


def profile_dataset(
    df: DataFrame,
    dataset_name: str,
) -> dict:
    """Profile basic dataset characteristics."""
    input_rows, distinct_rows, duplicate_rows = (
        count_exact_duplicates(df)
    )

    distinct_join_keys = (
        df.select(*JOIN_KEY)
        .distinct()
        .count()
    )

    key_counts = (
        df.groupBy(*JOIN_KEY)
        .count()
    )

    key_multiplicity = key_counts.agg(
        F.max("count").alias("maximum"),
        F.avg("count").alias("average"),
    ).first()

    return {
        "dataset": dataset_name,
        "total_rows": input_rows,
        "distinct_source_rows": distinct_rows,
        "exact_duplicate_rows": duplicate_rows,
        "distinct_join_keys": distinct_join_keys,
        "null_counts": get_null_counts(
            df,
            df.columns,
        ),
        "join_key_multiplicity": {
            "maximum_rows_per_key": int(
                key_multiplicity["maximum"] or 0
            ),
            "average_rows_per_key": float(
                key_multiplicity["average"] or 0
            ),
        },
    }


# ============================================================
# PART 3: PRIOR INFECTION PROFILING
# ============================================================

def profile_prior_infections(
    df: DataFrame,
) -> dict:
    """Profile prior infecting organisms and their intervals."""

    organism_distribution = (
        df.groupBy("prior_organism")
        .count()
        .orderBy(F.desc("count"))
        .limit(50)
    )

    interval_summary = df.agg(
        F.count(
            "days_since_prior_infection"
        ).alias("non_null_intervals"),

        F.min(
            "days_since_prior_infection"
        ).alias("minimum"),

        F.max(
            "days_since_prior_infection"
        ).alias("maximum"),

        F.avg(
            "days_since_prior_infection"
        ).alias("mean"),

        F.stddev(
            "days_since_prior_infection"
        ).alias("stddev"),

        F.sum(
            F.when(
                F.col("days_since_prior_infection") < 0,
                1,
            ).otherwise(0)
        ).alias("negative_intervals"),

        F.sum(
            F.when(
                F.col("days_since_prior_infection") == 0,
                1,
            ).otherwise(0)
        ).alias("zero_intervals"),

        F.sum(
            F.when(
                F.col("days_since_prior_infection").isNull(),
                1,
            ).otherwise(0)
        ).alias("missing_intervals"),

    ).first().asDict()

    quantile_values = df.approxQuantile(
        "days_since_prior_infection",
        [0.25, 0.50, 0.75, 0.95, 0.99],
        0.01,
    )

    quantile_names = [
        "p25",
        "p50",
        "p75",
        "p95",
        "p99",
    ]

    quantiles = {
        name: (
            quantile_values[index]
            if index < len(quantile_values)
            else None
        )
        for index, name in enumerate(quantile_names)
    }

    distinct_organisms = (
        df.select("prior_organism")
        .where(F.col("prior_organism").isNotNull())
        .distinct()
        .count()
    )

    empty_organisms = df.filter(
        F.col("prior_organism").isNotNull()
        & (F.trim(F.col("prior_organism")) == "")
    ).count()

    repeated_organism_groups = (
        df.groupBy(
            *JOIN_KEY,
            "prior_organism",
        )
        .count()
        .filter(F.col("count") > 1)
    )

    repeated_organism_group_count = (
        repeated_organism_groups.count()
    )

    repeated_organism_rows = (
        repeated_organism_groups
        .agg(
            F.sum("count").alias("rows")
        )
        .first()["rows"]
        or 0
    )

    return {
        "distinct_prior_organisms": distinct_organisms,
        "empty_organism_rows": empty_organisms,

        "intervals": {
            "non_null": int(
                interval_summary["non_null_intervals"] or 0
            ),
            "minimum": interval_summary["minimum"],
            "maximum": interval_summary["maximum"],
            "mean": interval_summary["mean"],
            "stddev": interval_summary["stddev"],

            "negative": int(
                interval_summary["negative_intervals"] or 0
            ),
            "zero": int(
                interval_summary["zero_intervals"] or 0
            ),
            "missing": int(
                interval_summary["missing_intervals"] or 0
            ),

            "quantiles": quantiles,
        },

        "repeated_organism_observations": {
            "groups_with_repeated_organism": (
                repeated_organism_group_count
            ),
            "rows_in_repeated_groups": int(
                repeated_organism_rows
            ),
        },

        "organism_distribution": [
            row.asDict(recursive=True)
            for row in organism_distribution.collect()
        ],
    }


# ============================================================
# PART 4: CULTURE SUSCEPTIBILITY PROFILING
# ============================================================

def profile_culture_cohort(
    df: DataFrame,
) -> tuple[dict, DataFrame]:
    """Profile culture susceptibility eligibility."""

    eligible_df = df.filter(
        get_eligibility_condition()
    )

    total_rows = df.count()
    eligible_rows = eligible_df.count()
    ineligible_rows = total_rows - eligible_rows

    eligibility_by_condition = {
        "negative_culture": df.filter(
            F.col("was_positive") == F.lit(False)
        ).count(),

        "missing_organism": df.filter(
            F.col("organism").isNull()
        ).count(),

        "missing_antibiotic": df.filter(
            F.col("antibiotic").isNull()
        ).count(),

        "missing_susceptibility": df.filter(
            F.col("susceptibility").isNull()
        ).count(),
    }

    return (
        {
            "total_culture_observations": total_rows,
            "eligible_susceptibility_observations": eligible_rows,
            "ineligible_susceptibility_observations": (
                ineligible_rows
            ),
            "eligibility_by_condition": (
                eligibility_by_condition
            ),
        },
        eligible_df,
    )


# ============================================================
# PART 5: JOIN-KEY AND RELATIONSHIP PROFILING
# ============================================================

def profile_relationships(
    eligible_cohort: DataFrame,
    prior_infection_df: DataFrame,
) -> dict:
    """Profile prior infection and eligible culture relationships."""

    prior_keys = (
        prior_infection_df
        .select(*JOIN_KEY)
        .distinct()
    )

    eligible_keys = (
        eligible_cohort
        .select(*JOIN_KEY)
        .distinct()
    )

    # Prior infection observations with eligible culture matches.
    prior_with_culture = prior_infection_df.join(
        eligible_keys,
        on=JOIN_KEY,
        how="left_semi",
    )

    # Prior infection observations without eligible culture matches.
    prior_without_culture = prior_infection_df.join(
        eligible_keys,
        on=JOIN_KEY,
        how="left_anti",
    )

    # Eligible culture observations with prior infection records.
    culture_with_prior = eligible_cohort.join(
        prior_keys,
        on=JOIN_KEY,
        how="left_semi",
    )

    # Eligible culture observations without prior infection records.
    culture_without_prior = eligible_cohort.join(
        prior_keys,
        on=JOIN_KEY,
        how="left_anti",
    )

    # Compare patient and encounter mappings for shared order IDs.
    prior_order_mappings = (
        prior_infection_df
        .select(
            "culture_order_id",
            "anon_id",
            "encounter_id",
        )
        .distinct()
        .select(
            "culture_order_id",
            F.col("anon_id").alias("prior_anon_id"),
            F.col("encounter_id").alias("prior_encounter_id"),
        )
    )

    cohort_order_mappings = (
        eligible_cohort
        .select(
            "culture_order_id",
            "anon_id",
            "encounter_id",
        )
        .distinct()
        .select(
            "culture_order_id",
            F.col("anon_id").alias("cohort_anon_id"),
            F.col("encounter_id").alias("cohort_encounter_id"),
        )
    )

    shared_order_mappings = prior_order_mappings.join(
        cohort_order_mappings,
        on="culture_order_id",
        how="inner",
    )

    inconsistent_order_ids = (
        shared_order_mappings
        .filter(
            ~F.col("prior_anon_id").eqNullSafe(
                F.col("cohort_anon_id")
            )
            | ~F.col("prior_encounter_id").eqNullSafe(
                F.col("cohort_encounter_id")
            )
        )
        .select("culture_order_id")
        .distinct()
        .count()
    )

    return {
        "prior_infection_observations_with_eligible_culture": (
            prior_with_culture.count()
        ),

        "prior_infection_observations_without_eligible_culture": (
            prior_without_culture.count()
        ),

        "eligible_culture_observations_with_prior_infection": (
            culture_with_prior.count()
        ),

        "eligible_culture_observations_without_prior_infection": (
            culture_without_prior.count()
        ),

        "distinct_prior_infection_keys": prior_keys.count(),

        "distinct_eligible_culture_keys": eligible_keys.count(),

        "shared_order_ids_with_patient_or_encounter_mismatch": (
            inconsistent_order_ids
        ),
    }


# ============================================================
# PART 6: EXPECTED JOIN CARDINALITY
# ============================================================

def calculate_expected_pairs(
    eligible_cohort: DataFrame,
    prior_infection_df: DataFrame,
) -> dict:
    """Calculate expected prior-infection and culture join cardinality."""

    prior_counts = (
        prior_infection_df
        .groupBy(*JOIN_KEY)
        .count()
        .withColumnRenamed(
            "count",
            "prior_infection_observation_count",
        )
    )

    culture_counts = (
        eligible_cohort
        .groupBy(*JOIN_KEY)
        .count()
        .withColumnRenamed(
            "count",
            "eligible_culture_observation_count",
        )
    )

    matched_counts = prior_counts.join(
        culture_counts,
        on=JOIN_KEY,
        how="inner",
    )

    expected_pairs = (
        matched_counts
        .agg(
            F.sum(
                F.col("prior_infection_observation_count")
                * F.col("eligible_culture_observation_count")
            ).alias("expected_pairs")
        )
        .first()["expected_pairs"]
        or 0
    )

    # Inspect the largest individual join-key contributions.
    largest_join_groups = (
        matched_counts
        .withColumn(
            "expected_pairs",
            F.col("prior_infection_observation_count")
            * F.col("eligible_culture_observation_count"),
        )
        .orderBy(F.desc("expected_pairs"))
        .limit(20)
    )

    return {
        "expected_prior_infection_culture_pairs": int(
            expected_pairs
        ),

        "largest_join_groups": [
            row.asDict(recursive=True)
            for row in largest_join_groups.collect()
        ],
    }


# ============================================================
# PART 7: CONSOLIDATED PROFILING REPORT
# ============================================================

def run_profiling(
    cohort_df: DataFrame,
    prior_infection_df: DataFrame,
) -> dict:
    """Execute all profiling sections."""

    logger.info("Profiling basic Silver datasets.")

    cohort_profile = profile_dataset(
        cohort_df,
        "silver_culture_cohort",
    )

    prior_profile = profile_dataset(
        prior_infection_df,
        "silver_prior_infecting_organism",
    )

    logger.info("Profiling prior infection observations.")

    infection_profile = profile_prior_infections(
        prior_infection_df
    )

    logger.info("Profiling culture susceptibility eligibility.")

    cohort_eligibility, eligible_cohort = (
        profile_culture_cohort(cohort_df)
    )

    logger.info("Profiling prior infection relationships.")

    relationship_profile = profile_relationships(
        eligible_cohort,
        prior_infection_df,
    )

    logger.info("Calculating expected join cardinality.")

    cardinality_profile = calculate_expected_pairs(
        eligible_cohort,
        prior_infection_df,
    )

    return {
        "profiled_at_utc": datetime.now(UTC).isoformat(),

        "transformation": (
            "silver_prior_infecting_organism"
        ),

        "datasets": {
            "cohort": cohort_profile,
            "prior_infection": prior_profile,
        },

        "prior_infection_profile": infection_profile,

        "culture_eligibility": cohort_eligibility,

        "relationship_profile": relationship_profile,

        "join_cardinality": cardinality_profile,
    }


def main() -> None:
    """Run profiling and persist the report."""
    configure_logging()

    spark = (
        SparkSession.builder
        .appName("profile_silver_prior_infecting_organism")
        .getOrCreate()
    )

    try:
        logger.info("Loading Silver datasets.")

        cohort_df, prior_infection_df = load_datasets(
            spark
        )

        report = run_profiling(
            cohort_df,
            prior_infection_df,
        )

        REPORT_DIR.mkdir(
            parents=True,
            exist_ok=True,
        )

        report_path = (
            REPORT_DIR / "prior_infection_profile.json"
        )

        report_path.write_text(
            json.dumps(
                report,
                indent=4,
                default=str,
            ),
            encoding="utf-8",
        )

        logger.info(
            "Profiling completed. Report saved to %s",
            report_path,
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
