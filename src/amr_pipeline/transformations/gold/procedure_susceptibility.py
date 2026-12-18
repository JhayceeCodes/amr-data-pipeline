
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


JOIN_KEY = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
]

OUTPUT_COLUMNS = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
    "procedure_name",
    "days_since_prior_procedure",
    "organism",
    "antibiotic",
    "susceptibility",
    "culture_type",
    "care_setting",
]


def standardize_procedure_names(df: DataFrame) -> DataFrame:
    normalized_name = F.lower(F.trim(F.col("procedure_name")))

    return df.withColumn(
        "procedure_name",
        F.when(
            normalized_name == "mechvent",
            "mechanical_ventilation",
        )
        .when(
            normalized_name == "cvc",
            "central_venous_catheter",
        )
        .otherwise(normalized_name),
    )


def validate_required_columns(
    df: DataFrame,
    required_columns: list[str],
    df_name: str,
) -> None:
    missing_columns = set(required_columns) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"{df_name} is missing required columns: {sorted(missing_columns)}"
        )


def transform_procedure_susceptibility(
    cohort_df: DataFrame,
    procedure_df: DataFrame,
) -> tuple[DataFrame, dict]:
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
        procedure_df,
        JOIN_KEY
        + [
            "procedure_name",
            "days_since_prior_procedure",
        ],
        "procedure_df",
    )

    # Filter for eligible susceptibility observations.
    eligibility_condition = (
        (F.col("was_positive") == F.lit(True))
        & F.col("organism").isNotNull()
        & F.col("antibiotic").isNotNull()
        & F.col("susceptibility").isNotNull()
    )

    eligible_cohort = cohort_df.filter(eligibility_condition)

    # Standardize procedure names before joining.
    procedure_df = standardize_procedure_names(procedure_df)

    # Generate procedure-culture pairs using an inner join.
    joined_df = eligible_cohort.join(
        procedure_df,
        on=JOIN_KEY,
        how="inner",
    )

    validate_required_columns(
        joined_df,
        OUTPUT_COLUMNS,
        "joined_df",
    )

    gold_df = joined_df.select(*OUTPUT_COLUMNS)

    # Input counts.
    cohort_input_rows = cohort_df.count()
    procedure_input_rows = procedure_df.count()

    # Eligible and ineligible culture observations.
    eligible_rows = eligible_cohort.count()
    ineligible_rows = cohort_input_rows - eligible_rows

    # Get distinct procedure join keys for relationship checks.
    # This prevents multiple procedures per order from inflating
    # matched and unmatched culture observation counts.
    procedure_keys = procedure_df.select(*JOIN_KEY).distinct()

    # Eligible culture observations with matching procedures.
    culture_with_procedures_rows = (
        eligible_cohort.join(
            procedure_keys,
            on=JOIN_KEY,
            how="left_semi",
        )
        .count()
    )

    # Eligible culture observations without matching procedures.
    culture_without_procedures_rows = (
        eligible_cohort.join(
            procedure_keys,
            on=JOIN_KEY,
            how="left_anti",
        )
        .count()
    )

    # Calculate expected pair count independently using join-key multiplicities.
    eligible_culture_counts = (
        eligible_cohort
        .groupBy(*JOIN_KEY)
        .count()
        .withColumnRenamed(
            "count",
            "culture_observation_count",
        )
    )

    procedure_counts = (
        procedure_df
        .groupBy(*JOIN_KEY)
        .count()
        .withColumnRenamed(
            "count",
            "procedure_observation_count",
        )
    )

    expected_output_rows = (
        eligible_culture_counts
        .join(
            procedure_counts,
            on=JOIN_KEY,
            how="inner",
        )
        .agg(
            F.sum(
                F.col("culture_observation_count")
                * F.col("procedure_observation_count")
            ).alias("expected_output_rows")
        )
        .first()["expected_output_rows"]
        or 0
    )

    # Actual matched procedure-culture pairs and Gold output count.
    output_rows = gold_df.count()
    matched_pairs = output_rows

    # Distinct procedure order keys.
    distinct_procedure_order_keys = procedure_keys.count()

    # Eligibility reconciliation.
    eligibility_reconciliation_passed = (
        cohort_input_rows == eligible_rows + ineligible_rows
    )

    # Relationship reconciliation.
    relationship_reconciliation_passed = (
        eligible_rows
        == culture_with_procedures_rows
        + culture_without_procedures_rows
    )

    # Final reconciliation.
    reconciliation_passed = (
        output_rows == expected_output_rows
        and eligibility_reconciliation_passed
        and relationship_reconciliation_passed
    )

    metrics = {
        "cohort_input_rows": cohort_input_rows,
        "procedure_input_rows": procedure_input_rows,
        "distinct_procedure_order_keys": distinct_procedure_order_keys,

        "eligible_susceptibility_observation_rows": eligible_rows,
        "ineligible_susceptibility_observation_rows": ineligible_rows,

        "eligible_culture_observations_with_procedures": (
            culture_with_procedures_rows
        ),
        "eligible_culture_observations_without_procedures": (
            culture_without_procedures_rows
        ),

        "matched_procedure_culture_pairs": matched_pairs,

        "expected_output_rows": expected_output_rows,
        "output_rows": output_rows,

        "eligibility_reconciliation_passed": (
            eligibility_reconciliation_passed
        ),
        "relationship_reconciliation_passed": (
            relationship_reconciliation_passed
        ),
        "reconciliation_passed": reconciliation_passed,
    }

    if not reconciliation_passed:
        raise ValueError(
            "Procedure-susceptibility reconciliation failed."
        )

    return gold_df, metrics
