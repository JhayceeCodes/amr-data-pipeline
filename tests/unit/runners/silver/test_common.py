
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


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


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
        transformation_version="1.0.0",
        source_path=project_root / "data/bronze/source",
        silver_path=project_root / "data/silver/output",
        quarantine_path=project_root / "data/silver/quarantine",
        staging_root=project_root / "data/silver/_staging",
        runs_root=project_root / "data/silver/runs",
        project_root=project_root,
        transform=lambda df: (
            df,
            df,
            {
                "input_rows": 2,
                "output_rows": 2,
                "quarantined_rows": 2,
            },
        ),
    )


@pytest.fixture
def staged_outputs(
    runner_config: SilverTransformationConfig,
) -> StagedOutputs:
    staging_path = runner_config.staging_root / "run-001"

    return StagedOutputs(
        run_id="run-001",
        staging_path=staging_path,
        silver_path=staging_path / "silver",
        quarantine_path=staging_path / "quarantine",
    )


@pytest.fixture
def successful_publication() -> PublicationResult:
    return PublicationResult(
        silver_published=True,
        quarantine_published=True,
        status="success",
    )


@pytest.fixture
def successful_validation() -> SimpleNamespace:
    return SimpleNamespace(
        passed=True,
        persisted_silver_rows=2,
        persisted_quarantine_rows=2,
    )


@pytest.fixture
def failed_validation() -> SimpleNamespace:
    return SimpleNamespace(
        passed=False,
        persisted_silver_rows=1,
        persisted_quarantine_rows=2,
    )


@pytest.fixture
def non_reusable_idempotency_result() -> SimpleNamespace:
    return SimpleNamespace(
        reusable=False,
        reason="No previous successful run report was found.",
        fingerprints={"source": "a" * 64},
        reused_from_run_id=None,
    )


@pytest.fixture
def reusable_idempotency_result() -> SimpleNamespace:
    return SimpleNamespace(
        reusable=True,
        reason="Matching successful run and published outputs found.",
        fingerprints={
            "source": "a" * 64,
            "silver_output": "b" * 64,
            "quarantine_output": "c" * 64,
        },
        reused_from_run_id="previous-run-001",
    )


@pytest.fixture
def matching_output_fingerprints() -> dict[str, str]:
    return {
        "silver_output": "b" * 64,
        "quarantine_output": "c" * 64,
    }


# ---------------------------------------------------------------------------
# Test helpers
# ---------------------------------------------------------------------------


def write_source_dataset(
    spark: SparkSession,
    config: SilverTransformationConfig,
) -> None:
    """Create a small Bronze Parquet dataset for runner tests."""

    dataframe = spark.createDataFrame(
        [(1,), (2,)],
        ["id"],
    )

    config.source_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    dataframe.write.mode("overwrite").parquet(
        str(config.source_path)
    )


def mock_report_persistence(
    monkeypatch: pytest.MonkeyPatch,
) -> Mock:
    """Mock run-report creation and persistence."""

    monkeypatch.setattr(
        common,
        "build_run_report",
        lambda **kwargs: kwargs,
    )

    write_report = Mock()

    monkeypatch.setattr(
        common,
        "write_run_report",
        write_report,
    )

    return write_report


def mock_non_reusable_run(
    monkeypatch: pytest.MonkeyPatch,
    idempotency_result: SimpleNamespace,
) -> Mock:
    """Configure an idempotency miss for a normal execution."""

    check = Mock(return_value=idempotency_result)

    monkeypatch.setattr(
        common,
        "check_silver_idempotency",
        check,
    )

    return check


def mock_staged_fingerprints(
    monkeypatch: pytest.MonkeyPatch,
    staged_outputs: StagedOutputs,
    fingerprints: dict[str, str],
) -> None:
    """Return deterministic fingerprints for staged outputs."""

    def calculate(path: Path) -> str:
        if path == staged_outputs.silver_path:
            return fingerprints["silver_output"]

        if path == staged_outputs.quarantine_path:
            return fingerprints["quarantine_output"]

        raise AssertionError(
            f"Unexpected path fingerprint request: {path}"
        )

    monkeypatch.setattr(
        common,
        "calculate_path_sha256",
        calculate,
    )


def mock_published_fingerprints(
    monkeypatch: pytest.MonkeyPatch,
    fingerprints: dict[str, str],
) -> None:
    """Return deterministic fingerprints for published outputs."""

    monkeypatch.setattr(
        common,
        "_fingerprint_published_outputs",
        lambda silver_path, quarantine_path: dict(fingerprints),
    )


def configure_successful_execution(
    monkeypatch: pytest.MonkeyPatch,
    runner_config: SilverTransformationConfig,
    staged_outputs: StagedOutputs,
    successful_validation: SimpleNamespace,
    successful_publication: PublicationResult,
) -> tuple[Mock, Mock]:
    """Configure staging, validation and publication for a successful run."""

    monkeypatch.setattr(
        common,
        "create_staging_paths",
        lambda **kwargs: staged_outputs,
    )

    write_staged = Mock()

    monkeypatch.setattr(
        common,
        "write_staged_outputs",
        write_staged,
    )

    monkeypatch.setattr(
        common,
        "validate_staged_outputs",
        lambda **kwargs: successful_validation,
    )

    publish = Mock(return_value=successful_publication)

    monkeypatch.setattr(
        common,
        "publish_staged_outputs",
        publish,
    )

    return write_staged, publish


# ---------------------------------------------------------------------------
# Successful execution
# ---------------------------------------------------------------------------


def test_runner_executes_and_publishes_successfully(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    staged_outputs: StagedOutputs,
    successful_publication: PublicationResult,
    successful_validation: SimpleNamespace,
    non_reusable_idempotency_result: SimpleNamespace,
    matching_output_fingerprints: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write_source_dataset(spark, runner_config)

    check = mock_non_reusable_run(
        monkeypatch,
        non_reusable_idempotency_result,
    )

    write_staged, publish = configure_successful_execution(
        monkeypatch,
        runner_config,
        staged_outputs,
        successful_validation,
        successful_publication,
    )

    mock_staged_fingerprints(
        monkeypatch,
        staged_outputs,
        matching_output_fingerprints,
    )

    mock_published_fingerprints(
        monkeypatch,
        matching_output_fingerprints,
    )

    write_report = mock_report_persistence(monkeypatch)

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

    assert result.fingerprints == {
        "source": "a" * 64,
        "silver_output": "b" * 64,
        "quarantine_output": "c" * 64,
    }

    check.assert_called_once()

    assert check.call_args.kwargs["transformation"] == (
        runner_config.transformation
    )

    assert check.call_args.kwargs["transformation_version"] == (
        runner_config.transformation_version
    )

    write_staged.assert_called_once()
    publish.assert_called_once()
    write_report.assert_called_once()


# ---------------------------------------------------------------------------
# Idempotency behaviour
# ---------------------------------------------------------------------------


def test_runner_skips_matching_successful_run(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    reusable_idempotency_result: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transform = Mock(
        side_effect=runner_config.transform,
    )

    config = SilverTransformationConfig(
        transformation=runner_config.transformation,
        transformation_version=runner_config.transformation_version,
        source_path=runner_config.source_path,
        silver_path=runner_config.silver_path,
        quarantine_path=runner_config.quarantine_path,
        staging_root=runner_config.staging_root,
        runs_root=runner_config.runs_root,
        project_root=runner_config.project_root,
        transform=transform,
    )

    check = Mock(return_value=reusable_idempotency_result)

    monkeypatch.setattr(
        common,
        "check_silver_idempotency",
        check,
    )

    write_report = mock_report_persistence(monkeypatch)

    result = run_silver_transformation(
        spark=spark,
        config=config,
    )

    assert result.status == "skipped"
    assert result.staging is None
    assert result.validation is None
    assert result.publication is None

    assert result.reused_from_run_id == "previous-run-001"

    assert result.published_outputs == {
        "silver": True,
        "quarantine": True,
    }

    assert result.fingerprints == {
        "source": "a" * 64,
        "silver_output": "b" * 64,
        "quarantine_output": "c" * 64,
    }

    transform.assert_not_called()
    check.assert_called_once()
    write_report.assert_called_once()

    report = write_report.call_args.kwargs["report"]

    assert report["status"] == "skipped"
    assert report["reused_from_run_id"] == "previous-run-001"


@pytest.mark.parametrize(
    "transformation_version",
    ["1.0.1", "2.0.0"],
)
def test_runner_executes_when_version_changes(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    staged_outputs: StagedOutputs,
    successful_validation: SimpleNamespace,
    successful_publication: PublicationResult,
    non_reusable_idempotency_result: SimpleNamespace,
    matching_output_fingerprints: dict[str, str],
    transformation_version: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write_source_dataset(spark, runner_config)

    config = SilverTransformationConfig(
        transformation=runner_config.transformation,
        transformation_version=transformation_version,
        source_path=runner_config.source_path,
        silver_path=runner_config.silver_path,
        quarantine_path=runner_config.quarantine_path,
        staging_root=runner_config.staging_root,
        runs_root=runner_config.runs_root,
        project_root=runner_config.project_root,
        transform=runner_config.transform,
    )

    check = mock_non_reusable_run(
        monkeypatch,
        non_reusable_idempotency_result,
    )

    configure_successful_execution(
        monkeypatch,
        config,
        staged_outputs,
        successful_validation,
        successful_publication,
    )

    mock_staged_fingerprints(
        monkeypatch,
        staged_outputs,
        matching_output_fingerprints,
    )

    mock_published_fingerprints(
        monkeypatch,
        matching_output_fingerprints,
    )

    mock_report_persistence(monkeypatch)

    result = run_silver_transformation(
        spark=spark,
        config=config,
    )

    assert result.status == "success"

    assert check.call_args.kwargs["transformation_version"] == (
        transformation_version
    )


def test_runner_calculates_source_fingerprint_when_missing_from_idempotency_result(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    staged_outputs: StagedOutputs,
    successful_validation: SimpleNamespace,
    successful_publication: PublicationResult,
    matching_output_fingerprints: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write_source_dataset(spark, runner_config)

    idempotency_result = SimpleNamespace(
        reusable=False,
        reason="No previous successful run report was found.",
        fingerprints={},
        reused_from_run_id=None,
    )

    mock_non_reusable_run(
        monkeypatch,
        idempotency_result,
    )

    configure_successful_execution(
        monkeypatch,
        runner_config,
        staged_outputs,
        successful_validation,
        successful_publication,
    )

    fingerprint_calls: list[Path] = []

    def calculate(path: Path) -> str:
        fingerprint_calls.append(path)

        if path == runner_config.source_path:
            return "a" * 64

        if path == staged_outputs.silver_path:
            return matching_output_fingerprints["silver_output"]

        if path == staged_outputs.quarantine_path:
            return matching_output_fingerprints["quarantine_output"]

        raise AssertionError(f"Unexpected path: {path}")

    monkeypatch.setattr(
        common,
        "calculate_path_sha256",
        calculate,
    )

    mock_published_fingerprints(
        monkeypatch,
        matching_output_fingerprints,
    )

    mock_report_persistence(monkeypatch)

    result = run_silver_transformation(
        spark=spark,
        config=runner_config,
    )

    assert result.status == "success"
    assert result.fingerprints["source"] == "a" * 64
    assert runner_config.source_path in fingerprint_calls


# ---------------------------------------------------------------------------
# Existing output protection
# ---------------------------------------------------------------------------


def test_runner_does_not_overwrite_existing_outputs(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    non_reusable_idempotency_result: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner_config.silver_path.mkdir(parents=True)
    runner_config.quarantine_path.mkdir(parents=True)

    transform = Mock(return_value=(None, None, {}))

    config = SilverTransformationConfig(
        transformation=runner_config.transformation,
        transformation_version=runner_config.transformation_version,
        source_path=runner_config.source_path,
        silver_path=runner_config.silver_path,
        quarantine_path=runner_config.quarantine_path,
        staging_root=runner_config.staging_root,
        runs_root=runner_config.runs_root,
        project_root=runner_config.project_root,
        transform=transform,
    )

    check = mock_non_reusable_run(
        monkeypatch,
        non_reusable_idempotency_result,
    )

    write_report = mock_report_persistence(monkeypatch)

    result = run_silver_transformation(
        spark=spark,
        config=config,
    )

    assert result.status == "failed"
    assert "will not be overwritten" in result.error

    assert runner_config.silver_path.exists()
    assert runner_config.quarantine_path.exists()

    transform.assert_not_called()
    check.assert_called_once()
    write_report.assert_called_once()


def test_runner_rejects_existing_silver_output_even_if_quarantine_is_missing(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    non_reusable_idempotency_result: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner_config.silver_path.mkdir(parents=True)

    mock_non_reusable_run(
        monkeypatch,
        non_reusable_idempotency_result,
    )

    write_report = mock_report_persistence(monkeypatch)

    result = run_silver_transformation(
        spark=spark,
        config=runner_config,
    )

    assert result.status == "failed"
    assert runner_config.silver_path.exists()
    assert not runner_config.quarantine_path.exists()

    assert "will not be overwritten" in result.error
    write_report.assert_called_once()


# ---------------------------------------------------------------------------
# Validation and publication behaviour
# ---------------------------------------------------------------------------


def test_runner_does_not_publish_when_validation_fails(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    non_reusable_idempotency_result: SimpleNamespace,
    failed_validation: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write_source_dataset(spark, runner_config)

    mock_non_reusable_run(
        monkeypatch,
        non_reusable_idempotency_result,
    )

    staged_outputs = StagedOutputs(
        run_id="run-001",
        staging_path=runner_config.staging_root / "run-001",
        silver_path=runner_config.staging_root / "run-001" / "silver",
        quarantine_path=runner_config.staging_root / "run-001" / "quarantine",
    )

    monkeypatch.setattr(
        common,
        "create_staging_paths",
        lambda **kwargs: staged_outputs,
    )

    monkeypatch.setattr(
        common,
        "write_staged_outputs",
        Mock(),
    )

    monkeypatch.setattr(
        common,
        "validate_staged_outputs",
        lambda **kwargs: failed_validation,
    )

    publish = Mock()

    monkeypatch.setattr(
        common,
        "publish_staged_outputs",
        publish,
    )

    mock_report_persistence(monkeypatch)

    result = run_silver_transformation(
        spark=spark,
        config=runner_config,
    )

    assert result.status == "failed"
    assert result.validation_passed is False

    publish.assert_not_called()


def test_runner_detects_published_fingerprint_mismatch(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    staged_outputs: StagedOutputs,
    successful_validation: SimpleNamespace,
    successful_publication: PublicationResult,
    non_reusable_idempotency_result: SimpleNamespace,
    matching_output_fingerprints: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write_source_dataset(spark, runner_config)

    mock_non_reusable_run(
        monkeypatch,
        non_reusable_idempotency_result,
    )

    configure_successful_execution(
        monkeypatch,
        runner_config,
        staged_outputs,
        successful_validation,
        successful_publication,
    )

    mock_staged_fingerprints(
        monkeypatch,
        staged_outputs,
        matching_output_fingerprints,
    )

    mismatched_published_fingerprints = {
        "silver_output": "d" * 64,
        "quarantine_output": "c" * 64,
    }

    mock_published_fingerprints(
        monkeypatch,
        mismatched_published_fingerprints,
    )

    write_report = mock_report_persistence(monkeypatch)

    result = run_silver_transformation(
        spark=spark,
        config=runner_config,
    )

    assert result.status == "partial"
    assert result.error is not None
    assert "fingerprints differ" in result.error.lower()

    # Both outputs were published, but integrity verification failed.
    assert result.published_outputs == {
        "silver": True,
        "quarantine": True,
    }

    write_report.assert_called_once()


def test_runner_reports_publication_failure(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    staged_outputs: StagedOutputs,
    successful_validation: SimpleNamespace,
    matching_output_fingerprints: dict[str, str],
    non_reusable_idempotency_result: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write_source_dataset(spark, runner_config)

    mock_non_reusable_run(
        monkeypatch,
        non_reusable_idempotency_result,
    )

    publication = PublicationResult(
        silver_published=True,
        quarantine_published=False,
        status="partial",
        error="Quarantine publication failed.",
    )

    configure_successful_execution(
        monkeypatch,
        runner_config,
        staged_outputs,
        successful_validation,
        publication,
    )

    mock_staged_fingerprints(
        monkeypatch,
        staged_outputs,
        matching_output_fingerprints,
    )

    write_report = mock_report_persistence(monkeypatch)

    result = run_silver_transformation(
        spark=spark,
        config=runner_config,
    )

    assert result.status == "partial"

    assert result.published_outputs == {
        "silver": True,
        "quarantine": False,
    }

    assert result.error == "Quarantine publication failed."

    write_report.assert_called_once()


# ---------------------------------------------------------------------------
# Report persistence
# ---------------------------------------------------------------------------


def test_runner_raises_when_report_persistence_fails(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    non_reusable_idempotency_result: SimpleNamespace,
    failed_validation: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write_source_dataset(spark, runner_config)

    mock_non_reusable_run(
        monkeypatch,
        non_reusable_idempotency_result,
    )

    monkeypatch.setattr(
        common,
        "create_staging_paths",
        lambda staging_root, run_id: StagedOutputs(
            run_id=run_id,
            staging_path=staging_root / run_id,
            silver_path=staging_root / run_id / "silver",
            quarantine_path=staging_root / run_id / "quarantine",
        ),
    )

    monkeypatch.setattr(
        common,
        "write_staged_outputs",
        Mock(),
    )

    monkeypatch.setattr(
        common,
        "validate_staged_outputs",
        lambda **kwargs: failed_validation,
    )

    monkeypatch.setattr(
        common,
        "build_run_report",
        lambda **kwargs: kwargs,
    )

    monkeypatch.setattr(
        common,
        "write_run_report",
        Mock(side_effect=OSError("Disk unavailable")),
    )

    with pytest.raises(
        RuntimeError,
        match="could not be persisted",
    ):
        run_silver_transformation(
            spark=spark,
            config=runner_config,
        )


# ---------------------------------------------------------------------------
# Configuration validation
# ---------------------------------------------------------------------------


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


def test_runner_rejects_invalid_transformation_version(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
) -> None:
    invalid_config = SilverTransformationConfig(
        transformation=runner_config.transformation,
        transformation_version=" ",
        source_path=runner_config.source_path,
        silver_path=runner_config.silver_path,
        quarantine_path=runner_config.quarantine_path,
        staging_root=runner_config.staging_root,
        runs_root=runner_config.runs_root,
        project_root=runner_config.project_root,
        transform=runner_config.transform,
    )

    with pytest.raises(
        ValueError,
        match="transformation_version",
    ):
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


@pytest.mark.parametrize(
    ("status", "expected_exit_code"),
    [
        ("success", 0),
        ("skipped", 0),
        ("partial", 1),
        ("failed", 1),
    ],
)
def test_execute_silver_transformation_returns_expected_exit_code(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    status: str,
    expected_exit_code: int,
) -> None:
    caplog.set_level("INFO", logger=common.__name__)
    result = SimpleNamespace(
        status=status,
        run_id="run-001",
        report_path=runner_config.runs_root / "run-001.json",
        metrics={"input_rows": 100, "output_rows": 100},
        error="Transformation error" if status in {"partial", "failed"} else None,
    )

    execute = Mock(return_value=result)

    monkeypatch.setattr(
        common,
        "run_silver_transformation",
        execute,
    )

    exit_code = common.execute_silver_transformation(
        spark=spark,
        config=runner_config,
    )

    assert exit_code == expected_exit_code

    execute.assert_called_once_with(
        spark=spark,
        config=runner_config,
    )

    if status in {"success", "skipped"}:
        assert "Transformation completed" in caplog.text
        assert "run-001" in caplog.text

    else:
        assert "did not complete successfully" in caplog.text
        assert "Transformation error" in caplog.text


def test_execute_silver_transformation_handles_unexpected_exception(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    execute = Mock(
        side_effect=RuntimeError("Unexpected runner error")
    )

    monkeypatch.setattr(
        common,
        "run_silver_transformation",
        execute,
    )

    exit_code = common.execute_silver_transformation(
        spark=spark,
        config=runner_config,
    )

    assert exit_code == 1

    execute.assert_called_once_with(
        spark=spark,
        config=runner_config,
    )

    assert "Unexpected error executing Silver transformation" in caplog.text
    assert "Unexpected runner error" in caplog.text


def test_execute_silver_transformation_does_not_log_metrics_when_skipped(
    spark: SparkSession,
    runner_config: SilverTransformationConfig,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("INFO", logger=common.__name__)
    result = SimpleNamespace(
        status="skipped",
        run_id="run-002",
        report_path=runner_config.runs_root / "run-002.json",
        metrics={"input_rows": 100},
        error=None,
    )

    monkeypatch.setattr(
        common,
        "run_silver_transformation",
        Mock(return_value=result),
    )

    exit_code = common.execute_silver_transformation(
        spark=spark,
        config=runner_config,
    )

    assert exit_code == 0
    assert "Transformation completed" in caplog.text
    assert "Metrics:" not in caplog.text