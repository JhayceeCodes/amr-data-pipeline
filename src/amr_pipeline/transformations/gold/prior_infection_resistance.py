
"""Gold transformation for prior infection and antimicrobial resistance."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


JOIN_KEY = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
]

PRIOR_INFECTION_REQUIRED_COLUMNS = {
    *JOIN_KEY,
    "prior_organism",
    "days_since_prior_infection",
}

CULTURE_REQUIRED_COLUMNS = {
    *JOIN_KEY,
    "was_positive",
    "organism",
    "antibiotic",
    "susceptibility",
    "culture_type",
    "care_setting",
}

OUTPUT_COLUMNS = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
    "prior_organism",
    "days_since_prior_infection",
    "organism",
    "antibiotic",
    "susceptibility",
    "culture_type",
    "care_setting",
]


def validate_required_columns(
    df: DataFrame,
    required_columns: set[str],
    df_name: str,
) -> None:
    """Validate that a DataFrame contains the required columns."""
    missing_columns = required_columns - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"{df_name} is missing required columns: "
            f"{sorted(missing_columns)}"
        )


def get_eligible_culture_cohort(
    cohort_df: DataFrame,
) -> DataFrame:
    """Return positive cultures with complete susceptibility observations."""
    eligibility_condition = (
        (F.col("was_positive") == F.lit(True))
        & F.col("organism").isNotNull()
        & F.col("antibiotic").isNotNull()
        & F.col("susceptibility").isNotNull()
    )

    return cohort_df.filter(eligibility_condition)


def calculate_expected_pairs(
    prior_infection_df: DataFrame,
    eligible_cohort_df: DataFrame,
) -> int:
    """Calculate expected output rows independently from the final join."""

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
        eligible_cohort_df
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
    )

    return int(expected_pairs or 0)


def transform_prior_infection_resistance(
    prior_infection_df: DataFrame,
    cohort_df: DataFrame,
) -> tuple[DataFrame, dict]:
    """
    Transform prior infection observations into a culture susceptibility
    association dataset.

    Output grain:
        One prior-infection observation multiplied by one eligible
        culture susceptibility observation sharing the same composite key.
    """

    # --------------------------------------------------------
    # 1. Validate input schemas
    # --------------------------------------------------------

    validate_required_columns(
        prior_infection_df,
        PRIOR_INFECTION_REQUIRED_COLUMNS,
        "prior_infection_df",
    )

    validate_required_columns(
        cohort_df,
        CULTURE_REQUIRED_COLUMNS,
        "cohort_df",
    )

    # --------------------------------------------------------
    # 2. Profile input row counts
    # --------------------------------------------------------

    prior_infection_input_rows = prior_infection_df.count()
    cohort_input_rows = cohort_df.count()

    # --------------------------------------------------------
    # 3. Filter eligible susceptibility observations
    # --------------------------------------------------------

    eligible_cohort_df = get_eligible_culture_cohort(cohort_df)

    eligible_susceptibility_observation_rows = (
        eligible_cohort_df.count()
    )

    ineligible_susceptibility_observation_rows = (
        cohort_input_rows
        - eligible_susceptibility_observation_rows
    )

    # --------------------------------------------------------
    # 4. Identify matched and unmatched observations
    # --------------------------------------------------------

    prior_keys = (
        prior_infection_df
        .select(*JOIN_KEY)
        .distinct()
    )

    eligible_culture_keys = (
        eligible_cohort_df
        .select(*JOIN_KEY)
        .distinct()
    )

    prior_infection_observations_with_culture = (
        prior_infection_df
        .join(
            eligible_culture_keys,
            on=JOIN_KEY,
            how="left_semi",
        )
        .count()
    )

    prior_infection_observations_without_culture = (
        prior_infection_df
        .join(
            eligible_culture_keys,
            on=JOIN_KEY,
            how="left_anti",
        )
        .count()
    )

    eligible_culture_observations_with_prior_infection = (
        eligible_cohort_df
        .join(
            prior_keys,
            on=JOIN_KEY,
            how="left_semi",
        )
        .count()
    )

    eligible_culture_observations_without_prior_infection = (
        eligible_cohort_df
        .join(
            prior_keys,
            on=JOIN_KEY,
            how="left_anti",
        )
        .count()
    )

    # --------------------------------------------------------
    # 5. Calculate expected join cardinality
    # --------------------------------------------------------

    expected_output_rows = calculate_expected_pairs(
        prior_infection_df,
        eligible_cohort_df,
    )

    # --------------------------------------------------------
    # 6. Join prior infections with eligible cultures
    # --------------------------------------------------------

    joined_df = prior_infection_df.join(
        eligible_cohort_df,
        on=JOIN_KEY,
        how="inner",
    )

    gold_df = joined_df.select(*OUTPUT_COLUMNS)

    # --------------------------------------------------------
    # 7. Calculate actual output rows
    # --------------------------------------------------------

    output_rows = gold_df.count()

    # --------------------------------------------------------
    # 8. Reconciliation checks
    # --------------------------------------------------------

    prior_relationship_reconciliation_passed = (
        prior_infection_observations_with_culture
        + prior_infection_observations_without_culture
        == prior_infection_input_rows
    )

    culture_relationship_reconciliation_passed = (
        eligible_culture_observations_with_prior_infection
        + eligible_culture_observations_without_prior_infection
        == eligible_susceptibility_observation_rows
    )

    output_reconciliation_passed = (
        output_rows == expected_output_rows
    )

    reconciliation_passed = (
        prior_relationship_reconciliation_passed
        and culture_relationship_reconciliation_passed
        and output_reconciliation_passed
    )

    # --------------------------------------------------------
    # 9. Transformation metrics
    # --------------------------------------------------------

    metrics = {
        "prior_infection_input_rows": (
            prior_infection_input_rows
        ),
        "cohort_input_rows": cohort_input_rows,

        "eligible_susceptibility_observation_rows": (
            eligible_susceptibility_observation_rows
        ),
        "ineligible_susceptibility_observation_rows": (
            ineligible_susceptibility_observation_rows
        ),

        "prior_infection_observations_with_eligible_culture": (
            prior_infection_observations_with_culture
        ),
        "prior_infection_observations_without_eligible_culture": (
            prior_infection_observations_without_culture
        ),

        "eligible_culture_observations_with_prior_infection": (
            eligible_culture_observations_with_prior_infection
        ),
        "eligible_culture_observations_without_prior_infection": (
            eligible_culture_observations_without_prior_infection
        ),

        "expected_output_rows": expected_output_rows,
        "output_rows": output_rows,

        "prior_relationship_reconciliation_passed": (
            prior_relationship_reconciliation_passed
        ),
        "culture_relationship_reconciliation_passed": (
            culture_relationship_reconciliation_passed
        ),
        "output_reconciliation_passed": (
            output_reconciliation_passed
        ),
        "reconciliation_passed": reconciliation_passed,
    }

    return gold_df, metrics
