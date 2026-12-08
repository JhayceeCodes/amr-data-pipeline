
"""Shared orchestration for Silver transformations."""

from __future__ import annotations

import logging
import uuid

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable, Mapping

from pyspark.sql import DataFrame, SparkSession

from amr_pipeline.runners.silver.publishing import (
    PublicationResult,
    publish_staged_outputs,
)
from amr_pipeline.runners.silver.reporting import (
    build_run_report,
    write_run_report,
)
from amr_pipeline.runners.silver.staging import (
    StagedOutputs,
    create_staging_paths,
    write_staged_outputs,
)
from amr_pipeline.runners.silver.validation import (
    ValidationResult,
    validate_staged_outputs,
)


logger = logging.getLogger(__name__)


SilverTransformation = Callable[
    [DataFrame],
    tuple[DataFrame, DataFrame, Mapping[str, Any]],
]


@dataclass(frozen=True, slots=True)
class SilverTransformationConfig:
    """Configuration required to execute one Silver transformation."""

    transformation: str
    source_path: Path
    silver_path: Path
    quarantine_path: Path
    staging_root: Path
    runs_root: Path
    project_root: Path
    transform: SilverTransformation


@dataclass(frozen=True, slots=True)
class SilverRunResult:
    """Outcome of a complete Silver transformation run."""

    run_id: str
    transformation: str
    status: str
    started_at_utc: str
    completed_at_utc: str
    source_path: Path
    silver_path: Path
    quarantine_path: Path
    staging: StagedOutputs
    report_path: Path
    metrics: Mapping[str, Any]
    validation: ValidationResult | None
    publication: PublicationResult | None
    error: str | None = None

    @property
    def validation_passed(self) -> bool:
        """Whether persisted-count and reconciliation checks passed."""

        return (
            self.validation is not None
            and self.validation.passed
        )

    @property
    def published_outputs(self) -> dict[str, bool]:
        """Return publication states in run-report format."""

        if self.publication is None:
            return {
                "silver": False,
                "quarantine": False,
            }

        return self.publication.published_outputs


def _utc_now() -> datetime:
    """Return the current timezone-aware UTC datetime."""

    return datetime.now(UTC)


def _validate_config(config: SilverTransformationConfig) -> None:
    """Validate the static configuration before starting a run."""

    if not config.transformation or not config.transformation.strip():
        raise ValueError("transformation must be a non-empty string.")

    if not callable(config.transform):
        raise TypeError("config.transform must be callable.")

    path_fields = (
        "source_path",
        "silver_path",
        "quarantine_path",
        "staging_root",
        "runs_root",
        "project_root",
    )

    for field_name in path_fields:
        value = getattr(config, field_name)

        if value is None:
            raise ValueError(f"{field_name} cannot be None.")

    source_path = Path(config.source_path)
    silver_path = Path(config.silver_path)
    quarantine_path = Path(config.quarantine_path)
    staging_root = Path(config.staging_root)
    runs_root = Path(config.runs_root)

    if silver_path == quarantine_path:
        raise ValueError(
            "silver_path and quarantine_path must be different locations."
        )

    if staging_root in (source_path, silver_path, quarantine_path):
        raise ValueError(
            "staging_root must be separate from the source and final outputs."
        )

    if runs_root in (source_path, silver_path, quarantine_path):
        raise ValueError(
            "runs_root must be separate from the source and final outputs."
        )


def _build_error_message(exc: Exception) -> str:
    """Format an exception for the run report."""

    return f"{type(exc).__name__}: {exc}"


def run_silver_transformation(
    spark: SparkSession,
    config: SilverTransformationConfig,
) -> SilverRunResult:
    """Execute, validate, publish, and report one Silver transformation.

    Execution sequence:

        1. Validate the runner configuration.
        2. Generate a unique run ID.
        3. Read the Bronze Parquet source.
        4. Invoke the configured transformation function.
        5. Persist both outputs under the run-specific staging directory.
        6. Read back and validate the persisted outputs.
        7. Publish both outputs if validation passes.
        8. Persist the run report.

    A run is successful only when validation passes, both outputs are
    published, and the run report is persisted.

    Failed and partial executions are also reported whenever the report
    directory is writable.
    """

    _validate_config(config)

    run_id = str(uuid.uuid4())
    started_at_utc = _utc_now().isoformat()

    source_path = Path(config.source_path)
    silver_path = Path(config.silver_path)
    quarantine_path = Path(config.quarantine_path)
    staging_root = Path(config.staging_root)
    runs_root = Path(config.runs_root)
    project_root = Path(config.project_root)

    staging_path = staging_root / run_id
    report_path = runs_root / f"{run_id}.json"

    # Initialize these before the execution block so that a failure at any
    # stage can still produce a useful run report.
    staged_outputs = StagedOutputs(
        run_id=run_id,
        staging_path=staging_path,
        silver_path=staging_path / "silver",
        quarantine_path=staging_path / "quarantine",
    )
    metrics: dict[str, Any] = {}
    validation: ValidationResult | None = None
    publication: PublicationResult | None = None
    status = "failed"
    error: str | None = None

    logger.info(
        "Starting Silver transformation '%s' (run_id=%s).",
        config.transformation,
        run_id,
    )

    try:
        logger.info("Reading Bronze source from %s.", source_path)

        source_df = spark.read.parquet(str(source_path))

        logger.info(
            "Invoking transformation function for '%s'.",
            config.transformation,
        )

        silver_df, quarantine_df, transformation_metrics = (
            config.transform(source_df)
        )

        if not isinstance(silver_df, DataFrame):
            raise TypeError(
                "The transformation must return a PySpark DataFrame "
                "as its first value (Silver output)."
            )

        if not isinstance(quarantine_df, DataFrame):
            raise TypeError(
                "The transformation must return a PySpark DataFrame "
                "as its second value (quarantine output)."
            )

        if not isinstance(transformation_metrics, Mapping):
            raise TypeError(
                "The transformation must return a mapping as its "
                "third value (metrics)."
            )

        metrics = dict(transformation_metrics)

        logger.info(
            "Transformation returned %s metric(s).",
            len(metrics),
        )

        staged_outputs = create_staging_paths(
            staging_root=staging_root,
            run_id=run_id,
        )

        logger.info(
            "Writing staged outputs for run %s to %s.",
            run_id,
            staged_outputs.staging_path,
        )

        write_staged_outputs(
            silver_df=silver_df,
            quarantine_df=quarantine_df,
            staged_outputs=staged_outputs,
        )

        logger.info("Validating persisted outputs for run %s.", run_id)

        validation = validate_staged_outputs(
            spark=spark,
            silver_path=staged_outputs.silver_path,
            quarantine_path=staged_outputs.quarantine_path,
            metrics=metrics,
        )

        if not validation.passed:
            error = "Persisted output validation or row reconciliation failed."

            logger.error(
                "%s Run ID: %s. Staged data preserved at %s.",
                error,
                run_id,
                staged_outputs.staging_path,
            )

        else:
            logger.info(
                "Persisted output validation passed for run %s.",
                run_id,
            )

            publication = publish_staged_outputs(
                staged_outputs=staged_outputs,
                silver_path=silver_path,
                quarantine_path=quarantine_path,
            )

            if publication.passed:
                status = "success"
                logger.info(
                    "Both outputs published successfully for run %s.",
                    run_id,
                )

            else:
                status = publication.status
                error = publication.error or (
                    "One or more outputs could not be published."
                )

                logger.error(
                    "Output publication did not complete for run %s. "
                    "Status: %s.",
                    run_id,
                    status,
                )

    except Exception as exc:
        error = _build_error_message(exc)

        if publication is not None and (
            publication.silver_published
            or publication.quarantine_published
        ):
            status = "partial"

        logger.exception(
            "Silver transformation '%s' failed (run_id=%s).",
            config.transformation,
            run_id,
        )

    completed_at_utc = _utc_now().isoformat()

    report = build_run_report(
        run_id=run_id,
        transformation=config.transformation,
        status=status,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        source_path=source_path,
        silver_path=silver_path,
        quarantine_path=quarantine_path,
        staging_path=staged_outputs.staging_path,
        report_path=report_path,
        project_root=project_root,
        metrics=metrics,
        validation=validation,
        publication=publication,
        error=error,
    )

    try:
        write_run_report(
            report=report,
            report_path=report_path,
        )

    except Exception as report_exc:
        logger.critical(
            "Unable to persist the run report for '%s' (run_id=%s). "
            "Current run status: %s. Published outputs: %s. "
            "Original error: %s",
            config.transformation,
            run_id,
            status,
            (
                publication.published_outputs
                if publication is not None
                else {"silver": False, "quarantine": False}
            ),
            error,
            exc_info=True,
        )

        raise RuntimeError(
            f"Silver run {run_id} could not persist its run report. "
            f"Published outputs: "
            f"{publication.published_outputs if publication else {}}."
        ) from report_exc

    return SilverRunResult(
        run_id=run_id,
        transformation=config.transformation,
        status=status,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        source_path=source_path,
        silver_path=silver_path,
        quarantine_path=quarantine_path,
        staging=staged_outputs,
        report_path=report_path,
        metrics=metrics,
        validation=validation,
        publication=publication,
        error=error,
    )
