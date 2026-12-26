
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pyspark.sql import SparkSession

from amr_pipeline.runners.silver import common
from amr_pipeline.runners.silver.common import (
    SilverTransformationConfig,
    run_silver_transformation,
)
from amr_pipeline.runners.silver.publishing import PublicationResult
from amr_pipeline.runners.silver.staging import StagedOutputs


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("silver-runner-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture
def runner_config(tmp_path: Path) -> SilverTransformationConfig:
    project_root = tmp_path

    return SilverTransformationConfig(
        transformation="silver_test",
        source_path=project_root / "data/bronze/source",
        silver_path=project_root / "data/silver/output",
        quarantine_path=project_root / "data/silver/quarantine",
        staging_root=project_root / "data/silver/_staging",
        runs_root=project_root / "data/silver/runs",
        project_root=project_root,
        transform=lambda df: (df, df, {"output_rows": 2}),
    )


def test_runner_executes_and_publishes_successfully(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dataframe = spark.createDataFrame(
        [(1,), (2,)],
        ["id"],
    )

    runner_config.source_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    dataframe.write.mode("overwrite").parquet(
        str(runner_config.source_path)
    )

    staging_path = runner_config.staging_root / "run-001"

    staged_outputs = StagedOutputs(
        run_id="run-001",
        staging_path=staging_path,
        silver_path=staging_path / "silver",
        quarantine_path=staging_path / "quarantine",
    )

    monkeypatch.setattr(
        common,
        "create_staging_paths",
        lambda staging_root, run_id: staged_outputs,
    )

    write_staged = Mock()
    monkeypatch.setattr(
        common,
        "write_staged_outputs",
        write_staged,
    )

    validation = SimpleNamespace(passed=True)

    monkeypatch.setattr(
        common,
        "validate_staged_outputs",
        lambda **kwargs: validation,
    )

    publication = PublicationResult(
        silver_published=True,
        quarantine_published=True,
        status="success",
    )

    monkeypatch.setattr(
        common,
        "publish_staged_outputs",
        lambda **kwargs: publication,
    )

    monkeypatch.setattr(
        common,
        "build_run_report",
        lambda **kwargs: {"status": kwargs["status"]},
    )

    write_report = Mock()
    monkeypatch.setattr(
        common,
        "write_run_report",
        write_report,
    )

    result = run_silver_transformation(
        spark=spark,
        config=runner_config,
    )

    assert result.status == "success"
    assert result.validation_passed is True
    assert result.published_outputs == {
        "silver": True,
        "quarantine": True,
    }

    write_staged.assert_called_once()
    write_report.assert_called_once()


def test_runner_rejects_invalid_transformation(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
) -> None:
    invalid_config = SilverTransformationConfig(
        transformation=" ",
        source_path=runner_config.source_path,
        silver_path=runner_config.silver_path,
        quarantine_path=runner_config.quarantine_path,
        staging_root=runner_config.staging_root,
        runs_root=runner_config.runs_root,
        project_root=runner_config.project_root,
        transform=runner_config.transform,
    )

    with pytest.raises(ValueError, match="transformation"):
        run_silver_transformation(
            spark=spark,
            config=invalid_config,
        )


def test_runner_rejects_non_callable_transform(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
) -> None:
    invalid_config = SilverTransformationConfig(
        transformation="silver_test",
        source_path=runner_config.source_path,
        silver_path=runner_config.silver_path,
        quarantine_path=runner_config.quarantine_path,
        staging_root=runner_config.staging_root,
        runs_root=runner_config.runs_root,
        project_root=runner_config.project_root,
        transform=None,
    )

    with pytest.raises(TypeError, match="callable"):
        run_silver_transformation(
            spark=spark,
            config=invalid_config,
        )
