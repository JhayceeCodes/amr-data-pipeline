import json

from pathlib import Path
from typing import Mapping

import pytest

from pyspark.sql import DataFrame, SparkSession

from amr_pipeline.runners.gold.common import (
    GoldTransformationConfig,
    execute_gold_transformation,
    run_gold_transformation,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("gold-runner-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture
def gold_config(
    tmp_path: Path,
    spark: SparkSession,
) -> GoldTransformationConfig:
    project_root = tmp_path

    source_paths = {
        "cohort": project_root / "data/silver/cohort",
        "procedure": project_root / "data/silver/procedure",
    }

    source_df = spark.createDataFrame(
        [(1, "A"), (2, "B")],
        ["id", "value"],
    )

    for source_path in source_paths.values():
        source_df.write.mode("overwrite").parquet(str(source_path))

    def transform(
        sources: Mapping[str, DataFrame],
    ) -> tuple[DataFrame, dict]:
        cohort_df = sources["cohort"]

        return (
            cohort_df,
            {
                "output_rows": 2,
                "reconciliation_passed": True,
            },
        )

    return GoldTransformationConfig(
        transformation="gold_test",
        transformation_version="1.0.0",
        source_paths=source_paths,
        gold_path=project_root / "data/gold/gold_test",
        staging_root=project_root / "data/gold/_staging",
        runs_root=project_root / "data/gold/runs",
        project_root=project_root,
        transform=transform,
    )


def test_run_gold_transformation_publishes_successfully(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    result = run_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    assert result.status == "success"
    assert result.validation_passed is True
    assert result.published_outputs == {"gold": True}

    assert result.gold_path.is_dir()
    assert result.report_path.is_file()

    assert result.fingerprints["sources"].keys() == {
        "cohort",
        "procedure",
    }
    assert result.fingerprints["gold_output"]

    with result.report_path.open(encoding="utf-8") as source:
        report = json.load(source)

    assert report["status"] == "success"
    assert report["transformation"] == "gold_test"
    assert report["persisted_gold_rows"] == 2
    assert report["validation_passed"] is True


def test_run_gold_transformation_skips_unchanged_run(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    first_result = run_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    assert first_result.status == "success"

    second_result = run_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    assert second_result.status == "skipped"
    assert second_result.reused_from_run_id == first_result.run_id
    assert second_result.published_outputs == {"gold": True}
    assert second_result.report_path.is_file()

    with second_result.report_path.open(encoding="utf-8") as source:
        report = json.load(source)

    assert report["status"] == "skipped"
    assert report["reused_from_run_id"] == first_result.run_id


def test_run_gold_transformation_refuses_to_overwrite_changed_source_output(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    first_result = run_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    assert first_result.status == "success"

    changed_source = gold_config.source_paths["cohort"]

    changed_df = spark.createDataFrame(
        [(1, "CHANGED"), (2, "B")],
        ["id", "value"],
    )

    changed_df.write.mode("overwrite").parquet(str(changed_source))

    second_result = run_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    assert second_result.status == "failed"
    assert "FileExistsError" in second_result.error
    assert gold_config.gold_path.is_dir()


def test_run_gold_transformation_refuses_to_overwrite_changed_version(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    first_result = run_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    assert first_result.status == "success"

    changed_config = GoldTransformationConfig(
        transformation=gold_config.transformation,
        transformation_version="2.0.0",
        source_paths=gold_config.source_paths,
        gold_path=gold_config.gold_path,
        staging_root=gold_config.staging_root,
        runs_root=gold_config.runs_root,
        project_root=gold_config.project_root,
        transform=gold_config.transform,
    )

    result = run_gold_transformation(
        spark=spark,
        config=changed_config,
    )

    assert result.status == "failed"
    assert "FileExistsError" in result.error
    assert gold_config.gold_path.is_dir()


def test_run_gold_transformation_does_not_publish_failed_reconciliation(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    def failed_transform(
        sources: Mapping[str, DataFrame],
    ) -> tuple[DataFrame, dict]:
        return (
            sources["cohort"],
            {
                "output_rows": 2,
                "reconciliation_passed": False,
            },
        )

    config = GoldTransformationConfig(
        transformation="gold_failed_reconciliation",
        transformation_version="1.0.0",
        source_paths=gold_config.source_paths,
        gold_path=gold_config.project_root / "data/gold/failed",
        staging_root=gold_config.staging_root,
        runs_root=gold_config.runs_root,
        project_root=gold_config.project_root,
        transform=failed_transform,
    )

    result = run_gold_transformation(
        spark=spark,
        config=config,
    )

    assert result.status == "failed"
    assert result.validation_passed is False
    assert not config.gold_path.exists()
    assert result.report_path.is_file()


def test_run_gold_transformation_rejects_missing_output_rows_metric(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    def invalid_transform(
        sources: Mapping[str, DataFrame],
    ) -> tuple[DataFrame, dict]:
        return (
            sources["cohort"],
            {
                "reconciliation_passed": True,
            },
        )

    config = GoldTransformationConfig(
        transformation="gold_invalid_metrics",
        transformation_version="1.0.0",
        source_paths=gold_config.source_paths,
        gold_path=gold_config.project_root / "data/gold/invalid",
        staging_root=gold_config.staging_root,
        runs_root=gold_config.runs_root,
        project_root=gold_config.project_root,
        transform=invalid_transform,
    )

    result = run_gold_transformation(
        spark=spark,
        config=config,
    )

    assert result.status == "failed"
    assert "output_rows" in result.error
    assert not config.gold_path.exists()


def test_run_gold_transformation_rejects_non_boolean_reconciliation(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    def invalid_transform(
        sources: Mapping[str, DataFrame],
    ) -> tuple[DataFrame, dict]:
        return (
            sources["cohort"],
            {
                "output_rows": 2,
                "reconciliation_passed": 1,
            },
        )

    config = GoldTransformationConfig(
        transformation="gold_invalid_reconciliation",
        transformation_version="1.0.0",
        source_paths=gold_config.source_paths,
        gold_path=gold_config.project_root / "data/gold/invalid_reconciliation",
        staging_root=gold_config.staging_root,
        runs_root=gold_config.runs_root,
        project_root=gold_config.project_root,
        transform=invalid_transform,
    )

    result = run_gold_transformation(
        spark=spark,
        config=config,
    )

    assert result.status == "failed"
    assert "must be a Boolean" in result.error
    assert not config.gold_path.exists()


def test_run_gold_transformation_rejects_missing_source(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    missing_source = (
        gold_config.project_root / "data/silver/missing"
    )

    config = GoldTransformationConfig(
        transformation="gold_missing_source",
        transformation_version="1.0.0",
        source_paths={
            "cohort": missing_source,
        },
        gold_path=gold_config.project_root / "data/gold/missing_source",
        staging_root=gold_config.staging_root,
        runs_root=gold_config.runs_root,
        project_root=gold_config.project_root,
        transform=gold_config.transform,
    )

    result = run_gold_transformation(
        spark=spark,
        config=config,
    )

    assert result.status == "failed"
    assert "does not exist" in result.error
    assert not config.gold_path.exists()


def test_run_gold_transformation_rejects_empty_source_mapping(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    config = GoldTransformationConfig(
        transformation="gold_invalid_sources",
        transformation_version="1.0.0",
        source_paths={},
        gold_path=gold_config.gold_path,
        staging_root=gold_config.staging_root,
        runs_root=gold_config.runs_root,
        project_root=gold_config.project_root,
        transform=gold_config.transform,
    )

    with pytest.raises(ValueError, match="source_paths"):
        run_gold_transformation(
            spark=spark,
            config=config,
        )


def test_execute_gold_transformation_returns_zero_for_success(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    exit_code = execute_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    assert exit_code == 0


def test_execute_gold_transformation_returns_zero_for_skipped_run(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    first_exit_code = execute_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    second_exit_code = execute_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    assert first_exit_code == 0
    assert second_exit_code == 0


def test_execute_gold_transformation_returns_one_for_existing_output(
    spark: SparkSession,
    gold_config: GoldTransformationConfig,
) -> None:
    first_result = run_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    assert first_result.status == "success"

    changed_source = gold_config.source_paths["cohort"]

    changed_df = spark.createDataFrame(
        [(1, "CHANGED")],
        ["id", "value"],
    )

    changed_df.write.mode("overwrite").parquet(str(changed_source))

    exit_code = execute_gold_transformation(
        spark=spark,
        config=gold_config,
    )

    assert exit_code == 1