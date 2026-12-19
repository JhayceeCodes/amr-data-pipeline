
"""Tests for the Gold prior infection and resistance transformation."""

import pytest
from pyspark.sql import types as T

from amr_pipeline.transformations.gold.prior_infection_resistance import (
    OUTPUT_COLUMNS,
    transform_prior_infection_resistance,
)


PRIOR_INFECTION_SCHEMA = T.StructType(
    [
        T.StructField("anon_id", T.StringType(), True),
        T.StructField("encounter_id", T.LongType(), True),
        T.StructField("culture_order_id", T.LongType(), True),
        T.StructField("prior_organism", T.StringType(), True),
        T.StructField("days_since_prior_infection", T.IntegerType(), True),
    ]
)


CULTURE_SCHEMA = T.StructType(
    [
        T.StructField("anon_id", T.StringType(), True),
        T.StructField("encounter_id", T.LongType(), True),
        T.StructField("culture_order_id", T.LongType(), True),
        T.StructField("was_positive", T.BooleanType(), True),
        T.StructField("organism", T.StringType(), True),
        T.StructField("antibiotic", T.StringType(), True),
        T.StructField("susceptibility", T.StringType(), True),
        T.StructField("culture_type", T.StringType(), True),
        T.StructField("care_setting", T.StringType(), True),
    ]
)


@pytest.fixture
def infection_sources(spark):
    """Create representative prior-infection and culture observations."""

    prior_infection = spark.createDataFrame(
        [
            # Three distinct prior-infection observations for one key.
            ("P001", 101, 1001, "Escherichia", 10),
            ("P001", 101, 1001, "Escherichia", 20),
            ("P001", 101, 1001, "Klebsiella", 30),

            # Prior infection with an ineligible culture.
            ("P002", 102, 1002, "Pseudomonas", 40),

            # Prior infection without a matching culture.
            ("P003", 103, 1003, "Enterococcus", 50),
        ],
        schema=PRIOR_INFECTION_SCHEMA,
    )

    cohort = spark.createDataFrame(
        [
            # Two eligible susceptibility observations for P001.
            (
                "P001",
                101,
                1001,
                True,
                "ESCHERICHIA COLI",
                "AMPICILLIN",
                "Resistant",
                "urine",
                "inpatient",
            ),
            (
                "P001",
                101,
                1001,
                True,
                "ESCHERICHIA COLI",
                "CEFTRIAXONE",
                "Susceptible",
                "urine",
                "inpatient",
            ),

            # Negative culture: ineligible.
            (
                "P002",
                102,
                1002,
                False,
                "PSEUDOMONAS AERUGINOSA",
                "CIPROFLOXACIN",
                "Resistant",
                "blood",
                "inpatient",
            ),

            # Eligible culture without prior-infection records.
            # Optional attributes are deliberately null.
            (
                "P004",
                104,
                1004,
                True,
                "KLEBSIELLA PNEUMONIAE",
                "MEROPENEM",
                "Resistant",
                None,
                None,
            ),

            # Positive culture with missing susceptibility.
            (
                "P005",
                105,
                1005,
                True,
                "ESCHERICHIA COLI",
                "AMPICILLIN",
                None,
                "urine",
                "outpatient",
            ),

            # Positive culture with missing organism.
            (
                "P006",
                106,
                1006,
                True,
                None,
                "AMPICILLIN",
                "Resistant",
                "urine",
                "outpatient",
            ),
        ],
        schema=CULTURE_SCHEMA,
    )

    return prior_infection, cohort


def run_transformation(infection_sources):
    """Run the transformation using the shared fixture."""
    prior_infection, cohort = infection_sources

    return transform_prior_infection_resistance(
        prior_infection,
        cohort,
    )


def test_transformation_outputs_expected_columns(infection_sources):
    gold_df, _ = run_transformation(infection_sources)

    assert gold_df.columns == OUTPUT_COLUMNS

    assert len(gold_df.columns) == len(set(gold_df.columns))


def test_transformation_preserves_expected_pair_grain(
    infection_sources,
):
    gold_df, metrics = run_transformation(infection_sources)

    # Three prior-infection observations multiplied by
    # two eligible culture observations for the same key.
    assert gold_df.count() == 6

    assert metrics["expected_output_rows"] == 6
    assert metrics["output_rows"] == 6


def test_multiple_prior_infections_are_preserved(
    infection_sources,
):
    gold_df, _ = run_transformation(infection_sources)

    rows = (
        gold_df
        .filter(gold_df.anon_id == "P001")
        .select("prior_organism", "days_since_prior_infection")
        .distinct()
        .collect()
    )

    observed = {
        (row["prior_organism"], row["days_since_prior_infection"])
        for row in rows
    }

    assert observed == {
        ("Escherichia", 10),
        ("Escherichia", 20),
        ("Klebsiella", 30),
    }


def test_repeated_prior_organism_observations_are_not_deduplicated(
    infection_sources,
):
    gold_df, _ = run_transformation(infection_sources)

    repeated_organism_rows = (
        gold_df
        .filter(
            (gold_df.anon_id == "P001")
            & (gold_df.prior_organism == "Escherichia")
        )
        .count()
    )

    # Two Escherichia prior observations multiplied by
    # two eligible culture observations.
    assert repeated_organism_rows == 4


def test_multiple_culture_observations_are_preserved(
    infection_sources,
):
    gold_df, _ = run_transformation(infection_sources)

    culture_antibiotics = {
        row["antibiotic"]
        for row in (
            gold_df
            .filter(gold_df.anon_id == "P001")
            .select("antibiotic")
            .distinct()
            .collect()
        )
    }

    assert culture_antibiotics == {
        "AMPICILLIN",
        "CEFTRIAXONE",
    }


def test_ineligible_culture_observations_are_excluded(
    infection_sources,
):
    gold_df, metrics = run_transformation(infection_sources)

    # P002 has a negative culture.
    # P005 has missing susceptibility.
    # P006 has missing organism.
    excluded_patients = {"P002", "P005", "P006"}

    output_patients = {
        row["anon_id"]
        for row in gold_df.select("anon_id").distinct().collect()
    }

    assert excluded_patients.isdisjoint(output_patients)

    assert metrics["ineligible_susceptibility_observation_rows"] == 3


def test_prior_infections_without_eligible_culture_are_excluded(
    infection_sources,
):
    gold_df, metrics = run_transformation(infection_sources)

    assert (
        gold_df
        .filter(gold_df.anon_id == "P003")
        .count()
        == 0
    )

    assert (
        metrics[
            "prior_infection_observations_without_eligible_culture"
        ]
        == 2
    )


def test_eligible_cultures_without_prior_infection_are_excluded(
    infection_sources,
):
    gold_df, metrics = run_transformation(infection_sources)

    assert (
        gold_df
        .filter(gold_df.anon_id == "P004")
        .count()
        == 0
    )

    assert (
        metrics[
            "eligible_culture_observations_without_prior_infection"
        ]
        == 1
    )


def test_null_optional_culture_attributes_are_preserved(
    infection_sources,
):
    prior_infection, cohort = infection_sources

    # Add a prior infection for P004 so its eligible culture can match.
    additional_prior = prior_infection.sparkSession.createDataFrame(
        [
            ("P004", 104, 1004, "Klebsiella", 100),
        ],
        schema=PRIOR_INFECTION_SCHEMA,
    )

    updated_prior = prior_infection.unionByName(additional_prior)

    gold_df, _ = transform_prior_infection_resistance(
        updated_prior,
        cohort,
    )

    row = (
        gold_df
        .filter(gold_df.anon_id == "P004")
        .first()
    )

    assert row is not None
    assert row["culture_type"] is None
    assert row["care_setting"] is None


@pytest.mark.parametrize(
    "interval",
    [-10, 0, 10],
)
def test_interval_values_are_preserved(
    spark,
    interval,
):
    prior_infection = spark.createDataFrame(
        [
            ("P001", 101, 1001, "Escherichia", interval),
        ],
        schema=PRIOR_INFECTION_SCHEMA,
    )

    cohort = spark.createDataFrame(
        [
            (
                "P001",
                101,
                1001,
                True,
                "ESCHERICHIA COLI",
                "AMPICILLIN",
                "Resistant",
                "urine",
                "inpatient",
            ),
        ],
        schema=CULTURE_SCHEMA,
    )

    gold_df, _ = transform_prior_infection_resistance(
        prior_infection,
        cohort,
    )

    row = gold_df.first()

    assert row["days_since_prior_infection"] == interval


def test_metrics_report_source_and_output_counts(
    infection_sources,
):
    _, metrics = run_transformation(infection_sources)

    assert metrics["prior_infection_input_rows"] == 5
    assert metrics["cohort_input_rows"] == 6

    assert metrics["eligible_susceptibility_observation_rows"] == 3
    assert metrics["ineligible_susceptibility_observation_rows"] == 3

    assert (
        metrics[
            "prior_infection_observations_with_eligible_culture"
        ]
        == 3
    )

    assert (
        metrics[
            "prior_infection_observations_without_eligible_culture"
        ]
        == 2
    )

    assert (
        metrics[
            "eligible_culture_observations_with_prior_infection"
        ]
        == 2
    )

    assert (
        metrics[
            "eligible_culture_observations_without_prior_infection"
        ]
        == 1
    )

    assert metrics["expected_output_rows"] == 6
    assert metrics["output_rows"] == 6


def test_relationship_reconciliation_passes(
    infection_sources,
):
    _, metrics = run_transformation(infection_sources)

    assert metrics["prior_relationship_reconciliation_passed"] is True
    assert metrics["culture_relationship_reconciliation_passed"] is True
    assert metrics["output_reconciliation_passed"] is True
    assert metrics["reconciliation_passed"] is True


def test_missing_prior_infection_required_columns_raise_error(
    infection_sources,
):
    _, cohort = infection_sources

    invalid_prior = (
        infection_sources[0]
        .drop("prior_organism")
    )

    with pytest.raises(
        ValueError,
        match="prior_infection_df is missing required columns",
    ):
        transform_prior_infection_resistance(
            invalid_prior,
            cohort,
        )


def test_missing_culture_required_columns_raise_error(
    infection_sources,
):
    prior_infection, cohort = infection_sources

    invalid_cohort = cohort.drop("susceptibility")

    with pytest.raises(
        ValueError,
        match="cohort_df is missing required columns",
    ):
        transform_prior_infection_resistance(
            prior_infection,
            invalid_cohort,
        )


def test_empty_prior_infection_source_produces_empty_output(
    spark,
):
    empty_prior = spark.createDataFrame(
        [],
        schema=PRIOR_INFECTION_SCHEMA,
    )

    cohort = spark.createDataFrame(
        [
            (
                "P001",
                101,
                1001,
                True,
                "ESCHERICHIA COLI",
                "AMPICILLIN",
                "Resistant",
                "urine",
                "inpatient",
            ),
        ],
        schema=CULTURE_SCHEMA,
    )

    gold_df, metrics = transform_prior_infection_resistance(
        empty_prior,
        cohort,
    )

    assert gold_df.count() == 0
    assert metrics["expected_output_rows"] == 0
    assert metrics["output_rows"] == 0
    assert metrics["reconciliation_passed"] is True


def test_empty_culture_source_produces_empty_output(
    spark,
):
    prior_infection = spark.createDataFrame(
        [
            ("P001", 101, 1001, "Escherichia", 10),
        ],
        schema=PRIOR_INFECTION_SCHEMA,
    )

    empty_cohort = spark.createDataFrame(
        [],
        schema=CULTURE_SCHEMA,
    )

    gold_df, metrics = transform_prior_infection_resistance(
        prior_infection,
        empty_cohort,
    )

    assert gold_df.count() == 0
    assert metrics["expected_output_rows"] == 0
    assert metrics["output_rows"] == 0
    assert metrics["reconciliation_passed"] is True


def test_both_empty_sources_produce_empty_output(
    spark,
):
    empty_prior = spark.createDataFrame(
        [],
        schema=PRIOR_INFECTION_SCHEMA,
    )

    empty_cohort = spark.createDataFrame(
        [],
        schema=CULTURE_SCHEMA,
    )

    gold_df, metrics = transform_prior_infection_resistance(
        empty_prior,
        empty_cohort,
    )

    assert gold_df.count() == 0
    assert metrics["expected_output_rows"] == 0
    assert metrics["output_rows"] == 0
    assert metrics["reconciliation_passed"] is True
