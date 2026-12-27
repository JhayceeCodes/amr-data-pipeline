from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from amr_pipeline.runners.gold.validation import (
    ValidationResult,
    validate_staged_output,
)


@pytest.fixture
def staged_gold_path(tmp_path: Path) -> Path:
    path = tmp_path / "_staging" / "run-001" / "gold"
    path.mkdir(parents=True)

    return path


@pytest.fixture
def valid_metrics() -> dict:
    return {
        "output_rows": 100,
        "reconciliation_passed": True,
    }


@pytest.fixture
def spark_with_row_count() -> Mock:
    spark = Mock()
    spark.read.parquet.return_value.count.return_value = 100

    return spark


def test_validate_staged_output_successfully(
    staged_gold_path: Path,
    valid_metrics: dict,
    spark_with_row_count: Mock,
) -> None:
    result = validate_staged_output(
        spark=spark_with_row_count,
        gold_path=staged_gold_path,
        metrics=valid_metrics,
    )

    assert isinstance(result, ValidationResult)

    assert result.expected_output_rows == 100
    assert result.persisted_output_rows == 100
    assert result.persisted_counts_match is True
    assert result.transformation_reconciliation_passed is True
    assert result.passed is True

    spark_with_row_count.read.parquet.assert_called_once_with(
        str(staged_gold_path)
    )


def test_validate_staged_output_detects_row_count_mismatch(
    staged_gold_path: Path,
    valid_metrics: dict,
    spark_with_row_count: Mock,
) -> None:
    spark_with_row_count.read.parquet.return_value.count.return_value = 99

    result = validate_staged_output(
        spark=spark_with_row_count,
        gold_path=staged_gold_path,
        metrics=valid_metrics,
    )

    assert result.expected_output_rows == 100
    assert result.persisted_output_rows == 99
    assert result.persisted_counts_match is False
    assert result.passed is False


def test_validate_staged_output_detects_failed_reconciliation(
    staged_gold_path: Path,
    valid_metrics: dict,
    spark_with_row_count: Mock,
) -> None:
    valid_metrics["reconciliation_passed"] = False

    result = validate_staged_output(
        spark=spark_with_row_count,
        gold_path=staged_gold_path,
        metrics=valid_metrics,
    )

    assert result.persisted_counts_match is True
    assert result.transformation_reconciliation_passed is False
    assert result.passed is False


def test_validate_staged_output_rejects_non_mapping_metrics(
    staged_gold_path: Path,
    spark_with_row_count: Mock,
) -> None:
    with pytest.raises(TypeError, match="mapping"):
        validate_staged_output(
            spark=spark_with_row_count,
            gold_path=staged_gold_path,
            metrics=None,
        )


def test_validate_staged_output_requires_output_rows(
    staged_gold_path: Path,
    spark_with_row_count: Mock,
) -> None:
    with pytest.raises(KeyError, match="output_rows"):
        validate_staged_output(
            spark=spark_with_row_count,
            gold_path=staged_gold_path,
            metrics={
                "reconciliation_passed": True,
            },
        )


@pytest.mark.parametrize(
    "value",
    [
        True,
        100.0,
        "100",
        -1,
    ],
)
def test_validate_staged_output_rejects_invalid_output_rows(
    staged_gold_path: Path,
    spark_with_row_count: Mock,
    value: object,
) -> None:
    with pytest.raises((TypeError, ValueError)):
        validate_staged_output(
            spark=spark_with_row_count,
            gold_path=staged_gold_path,
            metrics={
                "output_rows": value,
                "reconciliation_passed": True,
            },
        )


def test_validate_staged_output_requires_reconciliation_status(
    staged_gold_path: Path,
    spark_with_row_count: Mock,
) -> None:
    with pytest.raises(
        KeyError,
        match="reconciliation_passed",
    ):
        validate_staged_output(
            spark=spark_with_row_count,
            gold_path=staged_gold_path,
            metrics={
                "output_rows": 100,
            },
        )


@pytest.mark.parametrize(
    "value",
    [
        1,
        0,
        "true",
        None,
    ],
)
def test_validate_staged_output_rejects_invalid_reconciliation_status(
    staged_gold_path: Path,
    spark_with_row_count: Mock,
    value: object,
) -> None:
    with pytest.raises(TypeError, match="Boolean"):
        validate_staged_output(
            spark=spark_with_row_count,
            gold_path=staged_gold_path,
            metrics={
                "output_rows": 100,
                "reconciliation_passed": value,
            },
        )


def test_validate_staged_output_rejects_missing_dataset(
    tmp_path: Path,
    valid_metrics: dict,
    spark_with_row_count: Mock,
) -> None:
    missing_path = tmp_path / "missing_gold"

    with pytest.raises(FileNotFoundError, match="Staged Gold output"):
        validate_staged_output(
            spark=spark_with_row_count,
            gold_path=missing_path,
            metrics=valid_metrics,
        )


def test_validation_result_passed_requires_both_checks() -> None:
    result = ValidationResult(
        expected_output_rows=100,
        persisted_output_rows=100,
        persisted_counts_match=True,
        transformation_reconciliation_passed=False,
    )

    assert result.passed is False