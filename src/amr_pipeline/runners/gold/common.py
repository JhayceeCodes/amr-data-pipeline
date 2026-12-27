"""Shared orchestration for Gold transformations."""

from __future__ import annotations

import logging
import uuid

from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable, Mapping

from pyspark.sql import DataFrame, SparkSession

from amr_pipeline.runners.gold.idempotency import (
    IdempotencyResult,
    check_gold_idempotency,
)
from amr_pipeline.runners.gold.publishing import (
    PublicationResult,
    publish_staged_output,
)
from amr_pipeline.runners.gold.reporting import (
    build_run_report,
    write_run_report,
)
from amr_pipeline.runners.gold.staging import (
    StagedOutput,
    create_staging_path,
    write_staged_output,
)
from amr_pipeline.runners.gold.validation import (
    ValidationResult,
    validate_staged_output,
)
from amr_pipeline.utils.checksums import calculate_path_sha256


logger = logging.getLogger(__name__)


GoldTransformation = Callable[
    [Mapping[str, DataFrame]],
    tuple[DataFrame, Mapping[str, Any]],
]


@dataclass(frozen=True, slots=True)
class GoldTransformationConfig:
    """Configuration required to execute one Gold transformation."""

    transformation: str
    source_paths: Mapping[str, Path]
    gold_path: Path
    staging_root: Path
    runs_root: Path
    project_root: Path
    transform: GoldTransformation
    transformation_version: str = "1.0.0"


@dataclass(frozen=True, slots=True)
class GoldRunResult:
    """Outcome of a complete or reused Gold transformation run."""

    run_id: str
    transformation: str
    status: str
    started_at_utc: str
    completed_at_utc: str
    source_paths: Mapping[str, Path]
    gold_path: Path
    staging: StagedOutput | None
    report_path: Path
    metrics: Mapping[str, Any]
    validation: ValidationResult | None
    publication: PublicationResult | None
    fingerprints: Mapping[str, Any] = field(default_factory=dict)
    reused_from_run_id: str | None = None
    error: str | None = None

    @property
    def validation_passed(self) -> bool:
        """Whether persisted-count and transformation checks passed."""

        return (
            self.validation is not None
            and self.validation.passed
        )

    @property
    def published_outputs(self) -> dict[str, bool]:
        """Return publication state in run-report format."""

        if self.status == "skipped":
            return {"gold": True}

        if self.publication is None:
            return {"gold": False}

        return self.publication.published_outputs


def _utc_now() -> datetime:
    """Return the current timezone-aware UTC datetime."""

    return datetime.now(UTC)


def _validate_config(config: GoldTransformationConfig) -> None:
    """Validate the static configuration before starting a run."""

    if not isinstance(config.transformation, str) or (
        not config.transformation.strip()
    ):
        raise ValueError("transformation must be a non-empty string.")

    if not isinstance(config.transformation_version, str) or (
        not config.transformation_version.strip()
    ):
        raise ValueError(
            "transformation_version must be a non-empty string."
        )

    if not callable(config.transform):
        raise TypeError("config.transform must be callable.")

    if not isinstance(config.source_paths, Mapping) or not config.source_paths:
        raise ValueError("source_paths must be a non-empty mapping.")

    if any(
        not isinstance(name, str) or not name.strip()
        for name in config.source_paths
    ):
        raise ValueError(
            "Every source dataset name must be a non-empty string."
        )

    path_fields = (
        "gold_path",
        "staging_root",
        "runs_root",
        "project_root",
    )

    for field_name in path_fields:
        if getattr(config, field_name) is None:
            raise ValueError(f"{field_name} cannot be None.")

    source_paths = {
        name: Path(path)
        for name, path in config.source_paths.items()
    }

    gold_path = Path(config.gold_path)
    staging_root = Path(config.staging_root)
    runs_root = Path(config.runs_root)
    project_root = Path(config.project_root)

    all_paths = {
        **{f"source:{name}": path for name, path in source_paths.items()},
        "gold": gold_path,
        "staging": staging_root,
        "runs": runs_root,
    }

    resolved_paths = {
        name: path.resolve()
        for name, path in all_paths.items()
    }

    # The Gold output cannot be the same location as an input.
    for name, source_path in source_paths.items():
        if source_path.resolve() == gold_path.resolve():
            raise ValueError(
                f"Gold output and source '{name}' must be different paths."
            )

    # Staging and run reports must not be stored inside source or output
    # directories. This prevents fingerprints from including runner files.
    protected_paths = [
        *source_paths.values(),
        gold_path,
    ]

    for protected_path in protected_paths:
        protected_path = protected_path.resolve()

        if staging_root.resolve() == protected_path:
            raise ValueError(
                "staging_root must be separate from all source and "
                "Gold output paths."
            )

        if runs_root.resolve() == protected_path:
            raise ValueError(
                "runs_root must be separate from all source and "
                "Gold output paths."
            )

        if staging_root.resolve().is_relative_to(protected_path):
            raise ValueError(
                "staging_root cannot be nested inside a source or "
                "Gold output directory."
            )

        if runs_root.resolve().is_relative_to(protected_path):
            raise ValueError(
                "runs_root cannot be nested inside a source or "
                "Gold output directory."
            )

    if staging_root.resolve() == runs_root.resolve():
        raise ValueError(
            "staging_root and runs_root must be different locations."
        )

    if staging_root.resolve().is_relative_to(runs_root.resolve()):
        raise ValueError("staging_root cannot be nested inside runs_root.")

    if runs_root.resolve().is_relative_to(staging_root.resolve()):
        raise ValueError("runs_root cannot be nested inside staging_root.")

    # project_root is required for stable relative paths in reports.
    if not project_root.exists():
        raise FileNotFoundError(
            f"Project root does not exist: {project_root}"
        )

    # Resolve paths once to catch accidental duplicate source aliases.
    if len(set(resolved_paths.values())) != len(resolved_paths):
        raise ValueError(
            "Source, output, staging and report paths must be distinct."
        )


def _build_error_message(exc: Exception) -> str:
    """Format an exception for the run report."""

    return f"{type(exc).__name__}: {exc}"


def _persist_report(
    *,
    report: Mapping[str, Any],
    report_path: Path,
) -> None:
    """Persist a report and raise a clear error if persistence fails."""

    try:
        write_run_report(
            report=report,
            report_path=report_path,
        )
    except Exception as exc:
        logger.critical(
            "Unable to persist Gold run report: %s",
            report_path,
            exc_info=True,
        )
        raise RuntimeError(
            f"Gold run report could not be persisted: {report_path}"
        ) from exc


def _build_report(
    *,
    run_id: str,
    config: GoldTransformationConfig,
    status: str,
    started_at_utc: str,
    completed_at_utc: str,
    staging_path: Path,
    report_path: Path,
    metrics: Mapping[str, Any],
    validation: ValidationResult | None,
    publication: PublicationResult | None,
    fingerprints: Mapping[str, Any],
    reused_from_run_id: str | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    """Build a report from the current run state."""

    return build_run_report(
        run_id=run_id,
        transformation=config.transformation,
        transformation_version=config.transformation_version,
        status=status,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        source_paths=config.source_paths,
        gold_path=Path(config.gold_path),
        staging_path=staging_path,
        report_path=report_path,
        project_root=Path(config.project_root),
        metrics=metrics,
        validation=validation,
        publication=publication,
        fingerprints=fingerprints,
        reused_from_run_id=reused_from_run_id,
        error=error,
    )


def _build_skipped_result(
    *,
    run_id: str,
    config: GoldTransformationConfig,
    started_at_utc: str,
    staging_path: Path,
    report_path: Path,
    idempotency: IdempotencyResult,
) -> GoldRunResult:
    """Persist a skipped-run report and return its result."""

    if not idempotency.reusable or not idempotency.reused_from_run_id:
        raise ValueError(
            "A skipped result requires a reusable idempotency result."
        )

    completed_at_utc = _utc_now().isoformat()

    report = _build_report(
        run_id=run_id,
        config=config,
        status="skipped",
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        staging_path=staging_path,
        report_path=report_path,
        metrics={},
        validation=None,
        publication=None,
        fingerprints=idempotency.fingerprints,
        reused_from_run_id=idempotency.reused_from_run_id,
    )

    _persist_report(
        report=report,
        report_path=report_path,
    )

    logger.info(
        "Skipping Gold transformation '%s'. Reusing successful run %s.",
        config.transformation,
        idempotency.reused_from_run_id,
    )

    return GoldRunResult(
        run_id=run_id,
        transformation=config.transformation,
        status="skipped",
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        source_paths=config.source_paths,
        gold_path=Path(config.gold_path),
        staging=None,
        report_path=report_path,
        metrics={},
        validation=None,
        publication=None,
        fingerprints=idempotency.fingerprints,
        reused_from_run_id=idempotency.reused_from_run_id,
    )


def run_gold_transformation(
    spark: SparkSession,
    config: GoldTransformationConfig,
) -> GoldRunResult:
    """Execute, validate, publish, and report one Gold transformation.

    Execution sequence:

        1. Validate the runner configuration.
        2. Generate a unique run ID.
        3. Check whether a previous successful execution can be reused.
        4. Reject an existing output that cannot safely be reused.
        5. Read all named Silver source datasets.
        6. Invoke the configured Gold transformation.
        7. Stage the Gold output.
        8. Validate persisted row count and transformation reconciliation.
        9. Fingerprint the staged output.
       10. Publish the output.
       11. Verify the published output fingerprint.
       12. Persist the run report.

    Existing Gold outputs are never overwritten automatically.

    A run is successful only when validation passes, publication
    succeeds, the published fingerprint matches the staged fingerprint,
    and the run report is persisted.
    """

    _validate_config(config)

    run_id = str(uuid.uuid4())
    started_at_utc = _utc_now().isoformat()

    source_paths = {
        name: Path(path)
        for name, path in config.source_paths.items()
    }

    gold_path = Path(config.gold_path)
    staging_root = Path(config.staging_root)
    runs_root = Path(config.runs_root)

    staging_path = staging_root / run_id
    report_path = runs_root / f"{run_id}.json"

    staged_output: StagedOutput | None = None
    metrics: dict[str, Any] = {}
    validation: ValidationResult | None = None
    publication: PublicationResult | None = None
    fingerprints: dict[str, Any] = {}
    status = "failed"
    error: str | None = None

    logger.info(
        "Starting Gold transformation '%s' version %s (run_id=%s).",
        config.transformation,
        config.transformation_version,
        run_id,
    )

    try:
        logger.info(
            "Checking idempotency for Gold transformation '%s'.",
            config.transformation,
        )

        idempotency = check_gold_idempotency(
            transformation=config.transformation,
            transformation_version=config.transformation_version,
            source_paths=source_paths,
            gold_path=gold_path,
            runs_dir=runs_root,
            project_root=Path(config.project_root),
        )

        fingerprints = dict(idempotency.fingerprints)

        if idempotency.reusable:
            return _build_skipped_result(
                run_id=run_id,
                config=config,
                started_at_utc=started_at_utc,
                staging_path=staging_path,
                report_path=report_path,
                idempotency=idempotency,
            )

        logger.info(
            "Gold transformation is not reusable: %s",
            idempotency.reason,
        )

        # An existing output must never be silently replaced. A changed
        # source or transformation version requires an explicit rebuild.
        if gold_path.exists():
            raise FileExistsError(
                "Existing Gold output cannot be safely reused and will "
                "not be overwritten. Archive or remove it through an "
                f"explicit rebuild procedure before retrying: {gold_path}"
            )

        # Validate all sources before reading any of them.
        for dataset_name, source_path in source_paths.items():
            if source_path.is_symlink():
                raise ValueError(
                    f"Silver source is a symbolic link "
                    f"({dataset_name}): {source_path}"
                )

            if not source_path.is_dir():
                raise FileNotFoundError(
                    f"Silver source does not exist or is not a directory "
                    f"({dataset_name}): {source_path}"
                )

        logger.info(
            "Reading %d Silver source dataset(s).",
            len(source_paths),
        )

        source_dfs = {
            name: spark.read.parquet(str(path))
            for name, path in source_paths.items()
        }

        logger.info(
            "Invoking Gold transformation '%s'.",
            config.transformation,
        )

        gold_df, transformation_metrics = config.transform(source_dfs)

        if not isinstance(gold_df, DataFrame):
            raise TypeError(
                "The Gold transformation must return a PySpark "
                "DataFrame as its first value."
            )

        if not isinstance(transformation_metrics, Mapping):
            raise TypeError(
                "The Gold transformation must return a mapping "
                "as its second value (metrics)."
            )

        metrics = dict(transformation_metrics)

        # Validate the required metrics before writing any output.
        if "output_rows" not in metrics:
            raise KeyError(
                "Gold transformation metrics must include 'output_rows'."
            )

        if "reconciliation_passed" not in metrics:
            raise KeyError(
                "Gold transformation metrics must include "
                "'reconciliation_passed'."
            )

        if not isinstance(metrics["reconciliation_passed"], bool):
            raise TypeError(
                "'reconciliation_passed' must be a Boolean."
            )

        logger.info(
            "Gold transformation returned %d metric(s).",
            len(metrics),
        )

        staged_output = create_staging_path(
            staging_root=staging_root,
            run_id=run_id,
        )

        logger.info(
            "Writing staged Gold output to %s.",
            staged_output.gold_path,
        )

        write_staged_output(
            gold_df=gold_df,
            staged_output=staged_output,
        )

        logger.info(
            "Validating persisted Gold output for run %s.",
            run_id,
        )

        validation = validate_staged_output(
            spark=spark,
            gold_path=staged_output.gold_path,
            metrics=metrics,
        )

        if not validation.passed:
            raise ValueError(
                "Gold output validation failed. "
                f"Expected rows={validation.expected_output_rows}, "
                f"persisted rows={validation.persisted_output_rows}, "
                "persisted count match="
                f"{validation.persisted_counts_match}, "
                "transformation reconciliation="
                f"{validation.transformation_reconciliation_passed}."
            )

        logger.info(
            "Gold output validation passed: %d rows.",
            validation.persisted_output_rows,
        )

        # Fingerprint the validated staged output before publication.
        staged_fingerprint = calculate_path_sha256(
            staged_output.gold_path
        )

        publication = publish_staged_output(
            staged_output=staged_output,
            gold_path=gold_path,
        )

        if not publication.passed:
            error = publication.error or "Gold publication failed."
            status = publication.status
            raise RuntimeError(error)

        # Verify the published output independently.
        published_fingerprint = calculate_path_sha256(gold_path)

        if published_fingerprint != staged_fingerprint:
            status = "partial"
            raise ValueError(
                "Published Gold output fingerprint differs from "
                "the validated staged output fingerprint."
            )

        fingerprints["gold_output"] = published_fingerprint
        status = "success"

        logger.info(
            "Gold output published and fingerprint-verified: %s",
            gold_path,
        )

    except Exception as exc:
        error = _build_error_message(exc)

        if status != "partial":
            if publication is not None and publication.gold_published:
                status = "partial"
            elif gold_path.exists() and not fingerprints.get("gold_output"):
                # The output may have been moved into place before a
                # subsequent verification or reporting operation failed.
                status = "partial"

        logger.exception(
            "Gold transformation '%s' failed (run_id=%s).",
            config.transformation,
            run_id,
        )

    # If an exception happened after publication, retain the actual
    # published fingerprint in the report when it can be calculated.
    if gold_path.is_dir() and "gold_output" not in fingerprints:
        try:
            fingerprints["gold_output"] = calculate_path_sha256(gold_path)
        except (OSError, ValueError, NotADirectoryError):
            logger.exception(
                "Unable to fingerprint published Gold output: %s",
                gold_path,
            )

    completed_at_utc = _utc_now().isoformat()

    report = _build_report(
        run_id=run_id,
        config=config,
        status=status,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        staging_path=(
            staged_output.staging_path
            if staged_output is not None
            else staging_path
        ),
        report_path=report_path,
        metrics=metrics,
        validation=validation,
        publication=publication,
        fingerprints=fingerprints,
        error=error,
    )

    _persist_report(
        report=report,
        report_path=report_path,
    )

    return GoldRunResult(
        run_id=run_id,
        transformation=config.transformation,
        status=status,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        source_paths=source_paths,
        gold_path=gold_path,
        staging=staged_output,
        report_path=report_path,
        metrics=metrics,
        validation=validation,
        publication=publication,
        fingerprints=fingerprints,
        error=error,
    )


def execute_gold_transformation(
    spark: SparkSession,
    config: GoldTransformationConfig,
) -> int:
    """Execute a Gold transformation and return its CLI exit code."""

    try:
        result = run_gold_transformation(
            spark=spark,
            config=config,
        )

        if result.status in {"success", "skipped"}:
            logger.info(
                "Gold transformation completed: status=%s, run_id=%s",
                result.status,
                result.run_id,
            )
            logger.info("Run report: %s", result.report_path)

            if result.status == "success":
                logger.info("Metrics: %s", result.metrics)

            return 0

        logger.error(
            "Gold transformation did not complete successfully: "
            "status=%s, error=%s",
            result.status,
            result.error,
        )
        return 1

    except Exception:
        logger.exception(
            "Unexpected error executing Gold transformation: %s",
            config.transformation,
        )
        return 1