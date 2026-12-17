
"""Tests for the Gold resistance history transformation."""

from datetime import datetime, timezone

import pytest
from pyspark.sql import types as T

from amr_pipeline.transformations.gold.resistance_history import (
    transform_resistance_history,
)


SCHEMA = T.StructType(
    [
        T.StructField("anon_id", T.StringType(), True),
        T.StructField("encounter_id", T.LongType(), True),
        T.StructField("culture_order_id", T.LongType(), True),
        T.StructField("culture_time", T.TimestampType(), True),
        T.StructField("organism", T.StringType(), True),
        T.StructField("antibiotic", T.StringType(), True),
        T.StructField(
            "resistant_time_to_culturetime",
            T.IntegerType(),
            True,
        ),
    ]
)


@pytest.fixture
def resistance_history_source(spark):
    """Create representative resistance-history observations."""
    records = [
        # Ordinary organism label.
        (
            "JC100001",
            100001,
            200001,
            datetime(2022, 1, 10, tzinfo=timezone.utc),
            "ESCHERICHIA COLI",
            "AMPICILLIN",
            120,
        ),
        # ZZZ prefix should be stripped.
        (
            "JC100002",
            100002,
            200002,
            datetime(2022, 2, 10, tzinfo=timezone.utc),
            "ZZZSTAPHYLOCOCCUS AUREUS",
            "VANCOMYCIN",
            365,
        ),
        # ZZ prefix should also be stripped.
        (
            "JC100003",
            100003,
            200003,
            datetime(2022, 3, 10, tzinfo=timezone.utc),
            "ZZKLEBSIELLA PNEUMONIAE",
            "CEFTRIAXONE",
            366,
        ),
        # Taxonomic synonym correction.
        (
            "JC100004",
            100004,
            200004,
            datetime(2022, 4, 10, tzinfo=timezone.utc),
            "CHRYSEOMONAS LUTEOLA",
            "CIPROFLOXACIN",
            1095,
        ),
        # Spelling correction.
        (
            "JC100005",
            100005,
            200005,
            datetime(2022, 5, 10, tzinfo=timezone.utc),
            "NORCARDIA WALLACEI",
            "TRIMETHOPRIM",
            1096,
        ),
        # Genus-level spelling correction.
        (
            "JC100006",
            100006,
            200006,
            datetime(2022, 6, 10, tzinfo=timezone.utc),
            "COMOMONAS",
            "GENTAMICIN",
            1826,
        ),
        # Prefix removal must happen before correction mapping.
        (
            "JC100007",
            100007,
            200007,
            datetime(2022, 7, 10, tzinfo=timezone.utc),
            "ZZCOMOMONAS",
            "GENTAMICIN",
            1827,
        ),
        # Unmapped organism must remain unchanged.
        (
            "JC100008",
            100008,
            200008,
            datetime(2022, 8, 10, tzinfo=timezone.utc),
            "UNMAPPED ORGANISM",
            "AMIKACIN",
            3652,
        ),
        # Prefix-like characters in the middle must remain untouched.
        (
            "JC100009",
            100009,
            200009,
            datetime(2022, 9, 10, tzinfo=timezone.utc),
            "PSEUDOMONAS ZZZ AERUGINOSA",
            "MEROPENEM",
            3653,
        ),
        # Negative interval should be retained and counted.
        (
            "JC100010",
            100010,
            200010,
            datetime(2022, 10, 10, tzinfo=timezone.utc),
            "PROTEUS MIRABILIS",
            "AMPICILLIN",
            -10,
        ),
        # Zero interval should be retained and counted.
        (
            "JC100011",
            100011,
            200011,
            datetime(2022, 11, 10, tzinfo=timezone.utc),
            "ENTEROCOCCUS FAECALIS",
            "VANCOMYCIN",
            0,
        ),
        # Missing interval should be retained and counted.
        (
            "JC100012",
            100012,
            200012,
            datetime(2022, 12, 10, tzinfo=timezone.utc),
            "PROTEUS MIRABILIS",
            "GENTAMICIN",
            None,
        ),
    ]

    return spark.createDataFrame(records, schema=SCHEMA)


def test_transform_preserves_all_input_rows(resistance_history_source):
    """The transformation should not filter or deduplicate observations."""
    gold_df, metrics = transform_resistance_history(
        resistance_history_source
    )

    assert gold_df.count() == resistance_history_source.count()
    assert metrics["input_rows"] == 12
    assert metrics["output_rows"] == 12


def test_transform_outputs_standardized_organism_value(
    resistance_history_source,
):
    """The Gold organism column should contain the standardized label."""
    gold_df, _ = transform_resistance_history(resistance_history_source)

    row = gold_df.filter(
        gold_df.anon_id == "JC100004"
    ).first()

    assert row["organism"] == "PSEUDOMONAS LUTEOLA"


def test_transform_strips_zz_and_zzz_prefixes(
    resistance_history_source,
):
    """Only ZZ or ZZZ prefixes at the beginning should be removed."""
    gold_df, _ = transform_resistance_history(resistance_history_source)

    actual = {
        row["anon_id"]: row["organism"]
        for row in gold_df.collect()
    }

    assert actual["JC100002"] == "STAPHYLOCOCCUS AUREUS"
    assert actual["JC100003"] == "KLEBSIELLA PNEUMONIAE"

    # Prefix-like characters elsewhere in the label must remain.
    assert actual["JC100009"] == "PSEUDOMONAS ZZZ AERUGINOSA"


@pytest.mark.parametrize(
    ("original", "expected"),
    [
        ("CHRYSEOMONAS LUTEOLA", "PSEUDOMONAS LUTEOLA"),
        ("NORCARDIA WALLACEI", "NOCARDIA WALLACEI"),
        ("COMOMONAS", "COMAMONAS"),
    ],
)
def test_transform_applies_approved_organism_corrections(
    spark,
    original,
    expected,
):
    """Apply only the explicitly approved organism corrections."""
    source = spark.createDataFrame(
        [
            (
                "JC200001",
                200001,
                300001,
                datetime(2022, 1, 1, tzinfo=timezone.utc),
                original,
                "AMPICILLIN",
                100,
            )
        ],
        schema=SCHEMA,
    )

    gold_df, _ = transform_resistance_history(source)

    row = gold_df.first()

    assert row["organism"] == expected


def test_transform_strips_prefix_before_applying_correction(
    resistance_history_source,
):
    """Prefix cleaning should precede organism correction mapping."""
    gold_df, _ = transform_resistance_history(resistance_history_source)

    row = gold_df.filter(
        gold_df.anon_id == "JC100007"
    ).first()

    assert row["organism"] == "COMAMONAS"


def test_transform_leaves_unmapped_organisms_unchanged(
    resistance_history_source,
):
    gold_df, _ = transform_resistance_history(resistance_history_source)

    row = gold_df.filter(
        gold_df.anon_id == "JC100008"
    ).first()

    assert row["organism"] == "UNMAPPED ORGANISM"


def test_transform_renames_resistance_interval_column(
    resistance_history_source,
):
    gold_df, _ = transform_resistance_history(resistance_history_source)

    assert "resistance_to_culture_days" in gold_df.columns
    assert "resistant_time_to_culturetime" not in gold_df.columns


@pytest.mark.parametrize(
    ("days", "expected_bucket"),
    [
        (1, "less_than_1_year"),
        (365, "less_than_1_year"),
        (366, "1_to_3_years"),
        (1095, "1_to_3_years"),
        (1096, "3_to_5_years"),
        (1826, "3_to_5_years"),
        (1827, "5_to_10_years"),
        (3652, "5_to_10_years"),
        (3653, "10_plus_years"),
        (5773, "10_plus_years"),
    ],
)
def test_transform_assigns_correct_interval_buckets(
    spark,
    days,
    expected_bucket,
):
    """Check the interval bucket boundaries."""
    source = spark.createDataFrame(
        [
            (
                "JC300001",
                300001,
                400001,
                datetime(2022, 1, 1, tzinfo=timezone.utc),
                "ESCHERICHIA COLI",
                "AMPICILLIN",
                days,
            )
        ],
        schema=SCHEMA,
    )

    gold_df, _ = transform_resistance_history(source)

    assert gold_df.first()["resistance_interval_year_bucket"] == (
        expected_bucket
    )


def test_transform_retains_and_flags_invalid_intervals(
    resistance_history_source,
):
    """Negative, zero, and missing intervals should not remove observations."""
    gold_df, metrics = transform_resistance_history(
        resistance_history_source
    )

    assert gold_df.count() == 12

    assert metrics["negative_interval_rows"] == 1
    assert metrics["zero_interval_rows"] == 1
    assert metrics["missing_interval_rows"] == 1

    actual = {
        row["anon_id"]: row["resistance_interval_year_bucket"]
        for row in gold_df.collect()
    }

    assert actual["JC100010"] == "invalid_negative_interval"
    assert actual["JC100011"] == "less_than_1_year"
    assert actual["JC100012"] == "missing"


def test_transform_reports_standardization_metrics(
    resistance_history_source,
):
    """Transformation metrics should reflect prefix and correction changes."""
    _, metrics = transform_resistance_history(resistance_history_source)

    assert metrics["input_rows"] == 12
    assert metrics["prefix_affected_rows"] == 3
    assert metrics["correction_affected_rows"] == 4
    assert metrics["standardized_rows"] == 6
    assert metrics["output_rows"] == 12


def test_transform_does_not_deduplicate_repeated_observations(spark):
    """Repeated observations should remain separate Gold records."""
    record = (
        "JC400001",
        400001,
        500001,
        datetime(2022, 1, 1, tzinfo=timezone.utc),
        "ESCHERICHIA COLI",
        "AMPICILLIN",
        120,
    )

    source = spark.createDataFrame(
        [record, record],
        schema=SCHEMA,
    )

    gold_df, metrics = transform_resistance_history(source)

    assert gold_df.count() == 2
    assert metrics["input_rows"] == 2
    assert metrics["output_rows"] == 2


def test_transform_handles_empty_dataframe(spark):
    """An empty input should produce an empty output and zero metrics."""
    source = spark.createDataFrame([], schema=SCHEMA)

    gold_df, metrics = transform_resistance_history(source)

    assert gold_df.count() == 0

    assert metrics == {
        "input_rows": 0,
        "prefix_affected_rows": 0,
        "correction_affected_rows": 0,
        "standardized_rows": 0,
        "null_organism_rows": 0,
        "empty_organism_rows": 0,
        "negative_interval_rows": 0,
        "zero_interval_rows": 0,
        "missing_interval_rows": 0,
        "output_rows": 0,
    }


def test_transform_raises_error_for_missing_required_columns(spark):
    """Missing required source columns should produce a clear error."""
    source = spark.createDataFrame(
        [("JC500001", "ESCHERICHIA COLI")],
        ["anon_id", "organism"],
    )

    with pytest.raises(
        ValueError,
        match="Silver microbial resistance is missing required columns",
    ):
        transform_resistance_history(source)


def test_transform_outputs_clean_organism_schema(
    resistance_history_source,
):
    """Gold should expose only the standardized organism column."""
    gold_df, _ = transform_resistance_history(
        resistance_history_source
    )

    assert "organism" in gold_df.columns
    assert "organism_standardized" not in gold_df.columns
    assert "_prefix_cleaned_organism" not in gold_df.columns

    row = gold_df.filter(
        gold_df.anon_id == "JC100004"
    ).first()

    assert row["organism"] == "PSEUDOMONAS LUTEOLA"