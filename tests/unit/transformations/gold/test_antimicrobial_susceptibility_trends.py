
"""Tests for the Gold antimicrobial susceptibility trends transformation."""

from datetime import datetime

import pytest
from pyspark.sql import types as T

from amr_pipeline.transformations.gold.antimicrobial_susceptibility_trends import (
    transform_antimicrobial_susceptibility_trends,
)


SCHEMA = T.StructType(
    [
        T.StructField("was_positive", T.BooleanType(), True),
        T.StructField("organism", T.StringType(), True),
        T.StructField("antibiotic", T.StringType(), True),
        T.StructField("susceptibility", T.StringType(), True),
        T.StructField("culture_time", T.TimestampType(), True),
    ]
)


@pytest.fixture
def culture_rows():
    return [
        # Eligible: complete positive culture observation.
        (
            True,
            "Escherichia coli",
            "Ampicillin",
            "Resistant",
            datetime(2021, 3, 15, 10, 30),
        ),
        # Eligible: non-standard but non-null susceptibility.
        (
            True,
            "Klebsiella pneumoniae",
            "Ceftriaxone",
            "Inconclusive",
            datetime(2022, 6, 20, 14, 0),
        ),
        # Eligible: null timestamp does not currently affect eligibility.
        (
            True,
            "Staphylococcus aureus",
            "Vancomycin",
            "Susceptible",
            None,
        ),
        # Excluded: negative culture.
        (
            False,
            None,
            None,
            None,
            datetime(2021, 3, 16, 11, 45),
        ),
        # Excluded: missing organism.
        (
            True,
            None,
            "Ampicillin",
            "Resistant",
            datetime(2021, 3, 17, 12, 0),
        ),
        # Excluded: missing antibiotic.
        (
            True,
            "Escherichia coli",
            None,
            "Resistant",
            datetime(2021, 3, 18, 12, 0),
        ),
        # Excluded: missing susceptibility.
        (
            True,
            "Escherichia coli",
            "Ampicillin",
            None,
            datetime(2021, 3, 19, 12, 0),
        ),
        # Excluded: null positive flag.
        (
            None,
            "Escherichia coli",
            "Ampicillin",
            "Resistant",
            datetime(2021, 3, 20, 12, 0),
        ),
    ]


def test_transforms_only_eligible_records(spark, culture_rows):
    source = spark.createDataFrame(culture_rows, SCHEMA)

    gold, metrics = transform_antimicrobial_susceptibility_trends(
        source
    )

    assert gold.count() == 3
    assert metrics == {
        "input_rows": 8,
        "eligible_rows": 3,
        "excluded_rows": 5,
    }


def test_derives_temporal_attributes(spark, culture_rows):
    source = spark.createDataFrame(culture_rows, SCHEMA)

    gold, _ = transform_antimicrobial_susceptibility_trends(
        source
    )

    row = gold.filter(
        "organism = 'Escherichia coli'"
    ).first()

    assert row.culture_year == 2021
    assert row.culture_month == 3
    assert row.culture_year_month == "2021-03"


def test_preserves_original_susceptibility_observations(
    spark,
    culture_rows,
):
    source = spark.createDataFrame(culture_rows, SCHEMA)

    gold, _ = transform_antimicrobial_susceptibility_trends(
        source
    )

    observations = {
        (row.organism, row.antibiotic, row.susceptibility)
        for row in gold.select(
            "organism",
            "antibiotic",
            "susceptibility",
        ).collect()
    }

    assert observations == {
        ("Escherichia coli", "Ampicillin", "Resistant"),
        ("Klebsiella pneumoniae", "Ceftriaxone", "Inconclusive"),
        ("Staphylococcus aureus", "Vancomycin", "Susceptible"),
    }


def test_null_culture_time_does_not_exclude_eligible_record(
    spark,
    culture_rows,
):
    source = spark.createDataFrame(culture_rows, SCHEMA)

    gold, _ = transform_antimicrobial_susceptibility_trends(
        source
    )

    row = gold.filter(
        "organism = 'Staphylococcus aureus'"
    ).first()

    assert row is not None
    assert row.culture_time is None
    assert row.culture_year is None
    assert row.culture_month is None
    assert row.culture_year_month is None


def test_does_not_deduplicate_repeated_observations(spark):
    observation = (
        True,
        "Escherichia coli",
        "Ampicillin",
        "Resistant",
        datetime(2021, 3, 15, 10, 30),
    )

    source = spark.createDataFrame(
        [observation, observation],
        SCHEMA,
    )

    gold, metrics = transform_antimicrobial_susceptibility_trends(
        source
    )

    assert gold.count() == 2
    assert metrics["input_rows"] == 2
    assert metrics["eligible_rows"] == 2
    assert metrics["excluded_rows"] == 0


def test_missing_required_column_fails(spark, culture_rows):
    source = spark.createDataFrame(
        culture_rows,
        SCHEMA,
    ).drop("susceptibility")

    with pytest.raises(
        ValueError,
        match="missing required columns",
    ):
        transform_antimicrobial_susceptibility_trends(source)


@pytest.mark.parametrize(
    "missing_column",
    [
        "was_positive",
        "organism",
        "antibiotic",
        "susceptibility",
        "culture_time",
    ],
)
def test_each_required_column_is_enforced(
    spark,
    culture_rows,
    missing_column,
):
    source = spark.createDataFrame(
        culture_rows,
        SCHEMA,
    ).drop(missing_column)

    with pytest.raises(
        ValueError,
        match="missing required columns",
    ):
        transform_antimicrobial_susceptibility_trends(source)


def test_empty_input_returns_zero_metrics(spark):
    source = spark.createDataFrame([], SCHEMA)

    gold, metrics = transform_antimicrobial_susceptibility_trends(
        source
    )

    assert gold.count() == 0
    assert metrics == {
        "input_rows": 0,
        "eligible_rows": 0,
        "excluded_rows": 0,
    }
