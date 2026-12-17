
"""Tests for the Gold antibiotic exposure and resistance transformation."""

from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

from amr_pipeline.transformations.gold.antibiotic_exposure_resistance import (
    OUTPUT_COLUMNS,
    transform_antibiotic_exposure_resistance,
)


PRIOR_MEDICATION_SCHEMA = T.StructType(
    [
        T.StructField("anon_id", T.StringType(), True),
        T.StructField("encounter_id", T.LongType(), True),
        T.StructField("culture_order_id", T.LongType(), True),
        T.StructField("medication", T.StringType(), True),
        T.StructField("days_since_prior_medication", T.IntegerType(), True),
        T.StructField("med_category", T.StringType(), True),
    ]
)

CLASS_EXPOSURE_SCHEMA = T.StructType(
    [
        T.StructField("anon_id", T.StringType(), True),
        T.StructField("encounter_id", T.LongType(), True),
        T.StructField("culture_order_id", T.LongType(), True),
        T.StructField("culture_time", T.TimestampType(), True),
        T.StructField("med_category", T.StringType(), True),
        T.StructField("medication", T.StringType(), True),
        T.StructField("antibiotic_class", T.StringType(), True),
        T.StructField("days_before_culture", T.IntegerType(), True),
    ]
)

SUBTYPE_EXPOSURE_SCHEMA = T.StructType(
    [
        T.StructField("anon_id", T.StringType(), True),
        T.StructField("encounter_id", T.LongType(), True),
        T.StructField("culture_order_id", T.LongType(), True),
        T.StructField("culture_time", T.TimestampType(), True),
        T.StructField("med_category", T.StringType(), True),
        T.StructField("medication", T.StringType(), True),
        T.StructField("subtype", T.StringType(), True),
        T.StructField("subtype_category", T.StringType(), True),
        T.StructField("days_since_prior_medication", T.IntegerType(), True),
    ]
)

CULTURE_SCHEMA = T.StructType(
    [
        T.StructField("anon_id", T.StringType(), True),
        T.StructField("encounter_id", T.LongType(), True),
        T.StructField("culture_order_id", T.LongType(), True),
        T.StructField("culture_time", T.TimestampType(), True),
        T.StructField("care_setting", T.StringType(), True),
        T.StructField("culture_type", T.StringType(), True),
        T.StructField("was_positive", T.BooleanType(), True),
        T.StructField("organism", T.StringType(), True),
        T.StructField("antibiotic", T.StringType(), True),
        T.StructField("susceptibility", T.StringType(), True),
    ]
)

CULTURE_TIME = datetime(2022, 1, 10, tzinfo=timezone.utc)


@pytest.fixture
def exposure_sources(spark):
    """Create representative prior medication, classification and culture data."""
    prior_medication = spark.createDataFrame(
        [
            # Positive interval.
            ("P001", 101, 1001, "Amoxicillin", 10, "Antibiotic"),
            # Zero interval.
            ("P002", 102, 1002, "Amoxicillin", 0, "Antibiotic"),
            # Missing interval.
            ("P003", 103, 1003, "Amoxicillin", None, "Antibiotic"),
            # Negative interval.
            ("P004", 104, 1004, "Amoxicillin", -2, "Antibiotic"),
            # Medication absent from classification sources.
            ("P005", 105, 1005, "Unknown Medication", 20, "Antibiotic"),
            # Missing medication name.
            ("P006", 106, 1006, None, 5, "Antibiotic"),
            # Category mismatch.
            ("P007", 107, 1007, "Amoxicillin", 5, "Other"),
            # Same medication, separate exposure observation.
            ("P008", 108, 1008, "Amoxicillin", 30, "Antibiotic"),
        ],
        schema=PRIOR_MEDICATION_SCHEMA,
    )

    class_exposure = spark.createDataFrame(
        [
            (
                "P001", 101, 1001, CULTURE_TIME,
                "Antibiotic", "Amoxicillin", "Beta Lactam", 10,
            ),
            (
                "P002", 102, 1002, CULTURE_TIME,
                "Antibiotic", "Amoxicillin", "Beta Lactam", 0,
            ),
            (
                "P003", 103, 1003, CULTURE_TIME,
                "Antibiotic", "Amoxicillin", "Beta Lactam", None,
            ),
        ],
        schema=CLASS_EXPOSURE_SCHEMA,
    )

    subtype_exposure = spark.createDataFrame(
        [
            (
                "P001", 101, 1001, CULTURE_TIME,
                "Antibiotic", "Amoxicillin",
                "Penicillin", "Beta Lactam", 10,
            ),
            (
                "P002", 102, 1002, CULTURE_TIME,
                "Antibiotic", "Amoxicillin",
                "Penicillin", "Beta Lactam", 0,
            ),
            (
                "P003", 103, 1003, CULTURE_TIME,
                "Antibiotic", "Amoxicillin",
                "Penicillin", "Beta Lactam", None,
            ),
        ],
        schema=SUBTYPE_EXPOSURE_SCHEMA,
    )

    culture_cohort = spark.createDataFrame(
        [
            (
                "P001", 101, 1001, CULTURE_TIME,
                "inpatient", "urine", True,
                "ESCHERICHIA COLI", "AMPICILLIN", "Resistant",
            ),
            (
                "P002", 102, 1002, CULTURE_TIME,
                "outpatient", "urine", True,
                "ESCHERICHIA COLI", "AMPICILLIN", "Susceptible",
            ),
            (
                "P003", 103, 1003, CULTURE_TIME,
                "inpatient", "blood", True,
                "KLEBSIELLA PNEUMONIAE", "CEFTRIAXONE", None,
            ),
            (
                "P004", 104, 1004, CULTURE_TIME,
                "inpatient", "urine", False,
                None, None, None,
            ),
            # A second observation for the same culture order.
            (
                "P001", 101, 1001, CULTURE_TIME,
                "inpatient", "urine", True,
                "ESCHERICHIA COLI", "CIPROFLOXACIN", "Susceptible",
            ),
        ],
        schema=CULTURE_SCHEMA,
    )

    return (
        prior_medication,
        class_exposure,
        subtype_exposure,
        culture_cohort,
    )


def run_transformation(sources):
    """Run the Gold transformation with the supplied source DataFrames."""
    return transform_antibiotic_exposure_resistance(*sources)


def add_eligible_culture_observation(
    spark,
    culture,
    anon_id,
    encounter_id,
    culture_order_id,
):
    """Add an eligible culture observation for a test exposure."""
    observation = spark.createDataFrame(
        [
            (
                anon_id,
                encounter_id,
                culture_order_id,
                CULTURE_TIME,
                "inpatient",
                "urine",
                True,
                "ESCHERICHIA COLI",
                "AMPICILLIN",
                "Resistant",
            )
        ],
        schema=CULTURE_SCHEMA,
    )

    return culture.unionByName(observation)


def test_transformation_outputs_expected_columns(exposure_sources):
    gold_df, _ = run_transformation(exposure_sources)

    assert gold_df.columns == OUTPUT_COLUMNS


def test_transformation_profiles_all_intervals_but_publishes_only_eligible(
    exposure_sources,
):
    gold_df, metrics = run_transformation(exposure_sources)

    # All source exposure intervals are profiled.
    assert metrics["zero_interval_rows"] == 1
    assert metrics["positive_interval_rows"] == 5
    assert metrics["negative_interval_rows"] == 1
    assert metrics["missing_interval_rows"] == 1

    # Only eligible culture observations appear in Gold.
    timings = {
        row["anon_id"]: row["exposure_timing"]
        for row in gold_df.select(
            "anon_id",
            "exposure_timing",
        ).distinct().collect()
    }

    assert timings["P001"] == "prior_day_exposure"
    assert timings["P002"] == "zero_day_interval"

    assert "P003" not in timings
    assert "P004" not in timings


def test_zero_interval_observation_is_not_dropped(exposure_sources):
    gold_df, _ = run_transformation(exposure_sources)

    zero_interval = gold_df.filter(
        gold_df.days_since_prior_medication == 0
    )

    assert zero_interval.count() == 1
    assert zero_interval.first()["exposure_timing"] == "zero_day_interval"


def test_classification_is_attached_to_matching_medication(exposure_sources):
    gold_df, _ = run_transformation(exposure_sources)

    row = gold_df.filter(gold_df.anon_id == "P001").first()

    assert row["prior_antibiotic_class"] == "Beta Lactam"
    assert row["prior_antibiotic_subtype"] == "Penicillin"


def test_medication_name_matching_ignores_case_and_outer_whitespace(
    exposure_sources,
):
    prior, class_df, subtype_df, culture = exposure_sources

    changed_prior = prior.withColumn(
        "medication",
        F.concat(
            F.lit(" "),
            F.lower(F.col("medication")),
            F.lit(" "),
        ),
    )

    gold_df, _ = transform_antibiotic_exposure_resistance(
        changed_prior,
        class_df,
        subtype_df,
        culture,
    )

    row = gold_df.filter(gold_df.anon_id == "P001").first()

    assert row["prior_antibiotic_class"] == "Beta Lactam"
    assert row["prior_antibiotic_subtype"] == "Penicillin"


def test_unmapped_medication_is_retained(exposure_sources, spark):
    prior, class_df, subtype_df, culture = exposure_sources

    culture = add_eligible_culture_observation(
        spark,
        culture,
        "P005",
        105,
        1005,
    )

    gold_df, metrics = transform_antibiotic_exposure_resistance(
        prior,
        class_df,
        subtype_df,
        culture,
    )

    row = gold_df.filter(gold_df.anon_id == "P005").first()

    assert row is not None
    assert row["prior_antibiotic_class"] is None
    assert row["prior_antibiotic_subtype"] is None
    assert metrics["classification_reference_unmatched_rows"] == 1


def test_missing_medication_name_is_retained(exposure_sources, spark):
    prior, class_df, subtype_df, culture = exposure_sources

    culture = add_eligible_culture_observation(
        spark,
        culture,
        "P006",
        106,
        1006,
    )

    gold_df, metrics = transform_antibiotic_exposure_resistance(
        prior,
        class_df,
        subtype_df,
        culture,
    )

    row = gold_df.filter(gold_df.anon_id == "P006").first()

    assert row is not None
    assert row["prior_medication"] is None
    assert row["prior_antibiotic_class"] is None
    assert row["prior_antibiotic_subtype"] is None
    assert metrics["classification_missing_medication_name_rows"] == 1


def test_category_mismatch_does_not_receive_classification(
    exposure_sources,
    spark,
):
    prior, class_df, subtype_df, culture = exposure_sources

    culture = add_eligible_culture_observation(
        spark,
        culture,
        "P007",
        107,
        1007,
    )

    gold_df, metrics = transform_antibiotic_exposure_resistance(
        prior,
        class_df,
        subtype_df,
        culture,
    )

    row = gold_df.filter(gold_df.anon_id == "P007").first()

    assert row is not None
    assert row["prior_antibiotic_class"] is None
    assert row["prior_antibiotic_subtype"] is None
    assert metrics["classification_category_mismatch_rows"] == 1


def test_multiple_class_mappings_raise_error(
    spark,
    exposure_sources,
):
    prior, _, subtype_df, culture = exposure_sources

    conflicting_class = spark.createDataFrame(
        [
            (
                "P001", 101, 1001, CULTURE_TIME,
                "Antibiotic", "Amoxicillin", "Beta Lactam", 10,
            ),
            (
                "P001", 101, 1001, CULTURE_TIME,
                "Antibiotic", "Amoxicillin", "Macrolide", 10,
            ),
        ],
        schema=CLASS_EXPOSURE_SCHEMA,
    )

    with pytest.raises(ValueError, match="invalid or ambiguous mappings"):
        transform_antibiotic_exposure_resistance(
            prior,
            conflicting_class,
            subtype_df,
            culture,
        )


def test_multiple_subtype_mappings_raise_error(
    spark,
    exposure_sources,
):
    prior, class_df, _, culture = exposure_sources

    conflicting_subtype = spark.createDataFrame(
        [
            (
                "P001", 101, 1001, CULTURE_TIME,
                "Antibiotic", "Amoxicillin",
                "Penicillin", "Beta Lactam", 10,
            ),
            (
                "P001", 101, 1001, CULTURE_TIME,
                "Antibiotic", "Amoxicillin",
                "Cephalosporin", "Beta Lactam", 10,
            ),
        ],
        schema=SUBTYPE_EXPOSURE_SCHEMA,
    )

    with pytest.raises(ValueError, match="invalid or ambiguous mappings"):
        transform_antibiotic_exposure_resistance(
            prior,
            class_df,
            conflicting_subtype,
            culture,
        )


def test_class_and_subtype_categories_must_agree(
    spark,
    exposure_sources,
):
    prior, class_df, _, culture = exposure_sources

    mismatched_subtype = spark.createDataFrame(
        [
            (
                "P001", 101, 1001, CULTURE_TIME,
                "Other", "Amoxicillin",
                "Penicillin", "Beta Lactam", 10,
            ),
        ],
        schema=SUBTYPE_EXPOSURE_SCHEMA,
    )

    with pytest.raises(ValueError, match="category mismatches"):
        transform_antibiotic_exposure_resistance(
            prior,
            class_df,
            mismatched_subtype,
            culture,
        )


def test_multiple_culture_observations_are_preserved(exposure_sources):
    gold_df, _ = run_transformation(exposure_sources)

    patient_rows = gold_df.filter(
        gold_df.anon_id == "P001"
    )

    assert patient_rows.count() == 2

    antibiotics = {
        row["antibiotic"]
        for row in patient_rows.select("antibiotic").collect()
    }

    assert antibiotics == {"AMPICILLIN", "CIPROFLOXACIN"}


def test_exposures_without_culture_observations_are_excluded(
    spark,
    exposure_sources,
):
    prior, class_df, subtype_df, _ = exposure_sources

    empty_culture = spark.createDataFrame(
        [],
        schema=CULTURE_SCHEMA,
    )

    gold_df, metrics = transform_antibiotic_exposure_resistance(
        prior,
        class_df,
        subtype_df,
        empty_culture,
    )

    assert gold_df.count() == 0
    assert metrics["exposure_rows_without_culture"] == prior.count()
    assert metrics["output_rows"] == 0


def test_gold_output_contains_only_eligible_susceptibility_observations(
    exposure_sources,
):
    gold_df, metrics = run_transformation(exposure_sources)

    assert gold_df.count() == 3
    assert metrics["eligible_susceptibility_observation_rows"] == 3
    assert metrics["ineligible_susceptibility_observation_rows"] == 6

    assert gold_df.filter(
        F.col("organism").isNull()
        | F.col("antibiotic").isNull()
        | F.col("susceptibility").isNull()
    ).count() == 0


def test_negative_culture_is_excluded_from_gold(exposure_sources):
    gold_df, metrics = run_transformation(exposure_sources)

    assert gold_df.filter(
        F.col("anon_id") == "P004"
    ).count() == 0

    assert metrics["ineligible_susceptibility_observation_rows"] == 6


def test_metrics_report_source_and_output_counts(exposure_sources):
    prior, class_df, subtype_df, culture = exposure_sources

    gold_df, metrics = run_transformation(exposure_sources)

    assert metrics["prior_medication_input_rows"] == prior.count()
    assert metrics["class_exposure_input_rows"] == class_df.count()
    assert metrics["subtype_exposure_input_rows"] == subtype_df.count()
    assert metrics["culture_cohort_input_rows"] == culture.count()

    assert metrics["output_rows"] == gold_df.count()
    assert metrics["matched_exposure_culture_pairs"] == 5
    assert metrics["eligible_susceptibility_observation_rows"] == 3
    assert metrics["ineligible_susceptibility_observation_rows"] == 6
    assert metrics["unmatched_exposure_output_rows"] == 4


def test_missing_required_columns_raise_clear_error(
    spark,
    exposure_sources,
):
    prior, class_df, subtype_df, culture = exposure_sources

    incomplete_prior = prior.drop("medication")

    with pytest.raises(
        ValueError,
        match="Silver prior medication is missing required columns",
    ):
        transform_antibiotic_exposure_resistance(
            incomplete_prior,
            class_df,
            subtype_df,
            culture,
        )


def test_empty_sources_produce_empty_output(spark):
    prior = spark.createDataFrame(
        [],
        schema=PRIOR_MEDICATION_SCHEMA,
    )
    class_df = spark.createDataFrame(
        [],
        schema=CLASS_EXPOSURE_SCHEMA,
    )
    subtype_df = spark.createDataFrame(
        [],
        schema=SUBTYPE_EXPOSURE_SCHEMA,
    )
    culture = spark.createDataFrame(
        [],
        schema=CULTURE_SCHEMA,
    )

    gold_df, metrics = transform_antibiotic_exposure_resistance(
        prior,
        class_df,
        subtype_df,
        culture,
    )

    assert gold_df.count() == 0
    assert metrics["prior_medication_input_rows"] == 0
    assert metrics["output_rows"] == 0
    assert metrics["zero_interval_rows"] == 0


def test_repeated_prior_medication_rows_are_not_deduplicated(
    spark,
    exposure_sources,
):
    prior, class_df, subtype_df, culture = exposure_sources

    repeated = prior.filter(prior.anon_id == "P001")
    repeated_prior = prior.unionByName(repeated)

    gold_df, metrics = transform_antibiotic_exposure_resistance(
        repeated_prior,
        class_df,
        subtype_df,
        culture,
    )

    # Two source exposure rows paired with two culture observations.
    assert gold_df.filter(gold_df.anon_id == "P001").count() == 4
    assert metrics["prior_medication_input_rows"] == 9
