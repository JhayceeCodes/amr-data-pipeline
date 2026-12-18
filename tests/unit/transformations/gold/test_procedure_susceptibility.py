
"""Tests for the Gold procedure susceptibility transformation."""

import pytest
from pyspark.sql import types as T

from amr_pipeline.transformations.gold.procedure_susceptibility import (
    OUTPUT_COLUMNS,
    transform_procedure_susceptibility,
)


COHORT_SCHEMA = T.StructType(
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


PROCEDURE_SCHEMA = T.StructType(
    [
        T.StructField("anon_id", T.StringType(), True),
        T.StructField("encounter_id", T.LongType(), True),
        T.StructField("culture_order_id", T.LongType(), True),
        T.StructField("procedure_name", T.StringType(), True),
        T.StructField("days_since_prior_procedure", T.IntegerType(), True),
    ]
)


@pytest.fixture
def cohort_rows():
    return [
        # Two eligible culture observations for the same order
        (
            "100001",
            200001,
            300001,
            True,
            "Escherichia coli",
            "Ampicillin",
            "Resistant",
            "urine",
            "inpatient",
        ),
        (
            "100001",
            200001,
            300001,
            True,
            "Escherichia coli",
            "Ciprofloxacin",
            "Susceptible",
            "urine",
            "inpatient",
        ),
        # Eligible culture observation without a matching procedure
        (
            "100002",
            200002,
            300002,
            True,
            "Klebsiella pneumoniae",
            "Ceftriaxone",
            "Resistant",
            "blood",
            "inpatient",
        ),
        # Ineligible: negative culture
        (
            "100003",
            200003,
            300003,
            False,
            "Escherichia coli",
            "Ampicillin",
            "Resistant",
            "urine",
            "outpatient",
        ),
        # Ineligible: missing susceptibility
        (
            "100004",
            200004,
            300004,
            True,
            "Staphylococcus aureus",
            "Vancomycin",
            None,
            "blood",
            "inpatient",
        ),
    ]


@pytest.fixture
def procedure_rows():
    return [
        # Two procedure observations for the first order
        (
            "100001",
            200001,
            300001,
            "CVC",
            30,
        ),
        (
            "100001",
            200001,
            300001,
            "MECHVENT",
            15,
        ),
        # Procedure without a matching culture order
        (
            "100005",
            200005,
            300005,
            "dialysis",
            45,
        ),
        # Procedure associated with an ineligible culture
        (
            "100003",
            200003,
            300003,
            "surgical_procedure",
            20,
        ),
        # Procedure associated with another ineligible culture
        (
            "100004",
            200004,
            300004,
            "urethral_catheter",
            10,
        ),
    ]


def create_cohort_df(spark, rows):
    return spark.createDataFrame(rows, schema=COHORT_SCHEMA)


def create_procedure_df(spark, rows):
    return spark.createDataFrame(rows, schema=PROCEDURE_SCHEMA)


def test_valid_procedure_culture_matches_are_returned(
    spark, cohort_rows, procedure_rows
):
    """Test that eligible culture observations with matching procedures are returned."""
    cohort_df = create_cohort_df(spark, cohort_rows)
    procedure_df = create_procedure_df(spark, procedure_rows)

    gold_df, _ = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    assert gold_df.count() == 4


def test_multiple_procedures_and_culture_observations_generate_all_pairs(
    spark, cohort_rows, procedure_rows
):
    """Test that multiple procedures and cultures produce every matching pair."""
    cohort_df = create_cohort_df(spark, cohort_rows)
    procedure_df = create_procedure_df(spark, procedure_rows)

    gold_df, metrics = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    # Two procedures × two eligible culture observations = four pairs.
    assert gold_df.count() == 4

    order_rows = gold_df.filter(
        (gold_df.anon_id == "100001")
        & (gold_df.encounter_id == 200001)
        & (gold_df.culture_order_id == 300001)
    )

    assert order_rows.count() == 4

    assert metrics["matched_procedure_culture_pairs"] == 4
    assert metrics["output_rows"] == 4


def test_unmatched_procedures_are_excluded(spark, cohort_rows, procedure_rows):
    """Test that procedures without a matching eligible culture are excluded."""
    cohort_df = create_cohort_df(spark, cohort_rows)
    procedure_df = create_procedure_df(spark, procedure_rows)

    gold_df, _ = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    assert (
        gold_df.filter(gold_df.anon_id == "100005").count()
        == 0
    )


def test_eligible_cultures_without_procedures_are_excluded(
    spark, cohort_rows, procedure_rows
):
    """Test that eligible culture observations without procedures are excluded."""
    cohort_df = create_cohort_df(spark, cohort_rows)
    procedure_df = create_procedure_df(spark, procedure_rows)

    gold_df, metrics = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    assert (
        gold_df.filter(gold_df.anon_id == "100002").count()
        == 0
    )

    assert metrics["eligible_culture_observations_without_procedures"] == 1


def test_ineligible_culture_observations_are_excluded(
    spark, cohort_rows, procedure_rows
):
    """Test that negative cultures and observations with missing required fields are excluded."""
    cohort_df = create_cohort_df(spark, cohort_rows)
    procedure_df = create_procedure_df(spark, procedure_rows)

    gold_df, metrics = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    assert gold_df.filter(gold_df.anon_id == "100003").count() == 0
    assert gold_df.filter(gold_df.anon_id == "100004").count() == 0

    assert metrics["ineligible_susceptibility_observation_rows"] == 2


@pytest.mark.parametrize(
    ("procedure_name", "expected_name"),
    [
        ("CVC", "central_venous_catheter"),
        ("cvc", "central_venous_catheter"),
        ("MECHVENT", "mechanical_ventilation"),
        (" mechvent ", "mechanical_ventilation"),
        ("DIALYSIS", "dialysis"),
    ],
)
def test_procedure_names_are_standardized(
    spark, procedure_name, expected_name
):
    """Test that procedure names are normalized and known aliases are standardized."""
    cohort_rows = [
        (
            "100001",
            200001,
            300001,
            True,
            "Escherichia coli",
            "Ampicillin",
            "Resistant",
            "urine",
            "inpatient",
        )
    ]

    procedure_rows = [
        (
            "100001",
            200001,
            300001,
            procedure_name,
            30,
        )
    ]

    cohort_df = create_cohort_df(spark, cohort_rows)
    procedure_df = create_procedure_df(spark, procedure_rows)

    gold_df, _ = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    record = gold_df.first()

    assert record["procedure_name"] == expected_name


def test_null_optional_culture_attributes_are_retained(spark):
    """Test that missing optional culture attributes do not exclude eligible observations."""
    cohort_rows = [
        (
            "100001",
            200001,
            300001,
            True,
            "Escherichia coli",
            "Ampicillin",
            "Resistant",
            None,
            None,
        )
    ]

    procedure_rows = [
        (
            "100001",
            200001,
            300001,
            "dialysis",
            30,
        )
    ]

    cohort_df = create_cohort_df(spark, cohort_rows)
    procedure_df = create_procedure_df(spark, procedure_rows)

    gold_df, _ = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    record = gold_df.first()

    assert record is not None
    assert record["culture_type"] is None
    assert record["care_setting"] is None


def test_negative_and_zero_procedure_intervals_are_retained(spark):
    """Test that negative and zero procedure intervals are preserved."""
    cohort_rows = [
        (
            "100001",
            200001,
            300001,
            True,
            "Escherichia coli",
            "Ampicillin",
            "Resistant",
            "urine",
            "inpatient",
        ),
        (
            "100002",
            200002,
            300002,
            True,
            "Klebsiella pneumoniae",
            "Ceftriaxone",
            "Susceptible",
            "blood",
            "inpatient",
        ),
    ]

    procedure_rows = [
        (
            "100001",
            200001,
            300001,
            "dialysis",
            -2,
        ),
        (
            "100002",
            200002,
            300002,
            "cvc",
            0,
        ),
    ]

    cohort_df = create_cohort_df(spark, cohort_rows)
    procedure_df = create_procedure_df(spark, procedure_rows)

    gold_df, _ = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    intervals = {
        row["anon_id"]: row["days_since_prior_procedure"]
        for row in gold_df.select(
            "anon_id",
            "days_since_prior_procedure",
        ).collect()
    }

    assert intervals == {
        "100001": -2,
        "100002": 0,
    }


def test_output_schema_matches_expected_columns(
    spark, cohort_rows, procedure_rows
):
    """Test that the Gold output contains exactly the expected columns."""
    cohort_df = create_cohort_df(spark, cohort_rows)
    procedure_df = create_procedure_df(spark, procedure_rows)

    gold_df, _ = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    assert gold_df.columns == OUTPUT_COLUMNS


def test_metrics_are_calculated_correctly(
    spark, cohort_rows, procedure_rows
):
    """Test that transformation metrics reflect the input and join relationships."""
    cohort_df = create_cohort_df(spark, cohort_rows)
    procedure_df = create_procedure_df(spark, procedure_rows)

    gold_df, metrics = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    assert metrics["cohort_input_rows"] == 5
    assert metrics["procedure_input_rows"] == 5
    assert metrics["distinct_procedure_order_keys"] == 4

    assert metrics["eligible_susceptibility_observation_rows"] == 3
    assert metrics["ineligible_susceptibility_observation_rows"] == 2

    assert metrics["eligible_culture_observations_with_procedures"] == 2
    assert metrics["eligible_culture_observations_without_procedures"] == 1

    assert metrics["matched_procedure_culture_pairs"] == 4
    assert metrics["expected_output_rows"] == 4
    assert metrics["output_rows"] == 4
    assert metrics["output_rows"] == gold_df.count()

    assert metrics["eligibility_reconciliation_passed"] is True
    assert metrics["relationship_reconciliation_passed"] is True
    assert metrics["reconciliation_passed"] is True


@pytest.mark.parametrize(
    ("df_name", "missing_column"),
    [
        ("cohort_df", "was_positive"),
        ("cohort_df", "susceptibility"),
        ("procedure_df", "procedure_name"),
        ("procedure_df", "days_since_prior_procedure"),
    ],
)
def test_missing_required_columns_raise_value_error(
    spark, df_name, missing_column
):
    """Test that missing required input columns raise a descriptive error."""
    cohort_fields = [
        field
        for field in COHORT_SCHEMA.fields
        if not (df_name == "cohort_df" and field.name == missing_column)
    ]

    procedure_fields = [
        field
        for field in PROCEDURE_SCHEMA.fields
        if not (df_name == "procedure_df" and field.name == missing_column)
    ]

    cohort_df = spark.createDataFrame(
        [],
        T.StructType(cohort_fields),
    )

    procedure_df = spark.createDataFrame(
        [],
        T.StructType(procedure_fields),
    )

    with pytest.raises(ValueError, match=missing_column):
        transform_procedure_susceptibility(
            cohort_df,
            procedure_df,
        )


def test_empty_inputs_return_empty_gold_dataframe(spark):
    """Test that empty input DataFrames produce an empty Gold DataFrame."""
    cohort_df = spark.createDataFrame([], COHORT_SCHEMA)
    procedure_df = spark.createDataFrame([], PROCEDURE_SCHEMA)

    gold_df, metrics = transform_procedure_susceptibility(
        cohort_df,
        procedure_df,
    )

    assert gold_df.count() == 0
    assert gold_df.columns == OUTPUT_COLUMNS

    assert metrics["cohort_input_rows"] == 0
    assert metrics["procedure_input_rows"] == 0
    assert metrics["eligible_susceptibility_observation_rows"] == 0
    assert metrics["matched_procedure_culture_pairs"] == 0
    assert metrics["output_rows"] == 0

    assert metrics["reconciliation_passed"] is True
